package dagster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Client talks strictly to Dagster OSS's public GraphQL API (never touches Dagster tables).
type Client struct {
	GraphQLURL   string
	LocationName string
	HTTP         *http.Client
}

func NewClient(graphqlURL, locationName string) *Client {
	if strings.TrimSpace(locationName) == "" {
		locationName = "ads_orchestrator"
	}
	return &Client{
		GraphQLURL:   strings.TrimRight(strings.TrimSpace(graphqlURL), "/"),
		LocationName: locationName,
		HTTP: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

func (c *Client) Enabled() bool {
	return c != nil && c.GraphQLURL != ""
}

type gqlRequest struct {
	Query     string         `json:"query"`
	Variables map[string]any `json:"variables,omitempty"`
}

type gqlResponse struct {
	Data   json.RawMessage `json:"data"`
	Errors []struct {
		Message string `json:"message"`
	} `json:"errors"`
}

func (c *Client) Do(ctx context.Context, query string, vars map[string]any, out any) error {
	if !c.Enabled() {
		return fmt.Errorf("Dagster GraphQL URL 未配置（ADS_DAGSTER_GRAPHQL_URL）")
	}
	body, err := json.Marshal(gqlRequest{Query: query, Variables: vars})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.GraphQLURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("连接 Dagster GraphQL 失败: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 10<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 400 {
		return fmt.Errorf("Dagster GraphQL HTTP %d: %s", resp.StatusCode, string(raw))
	}
	var gr gqlResponse
	if err := json.Unmarshal(raw, &gr); err != nil {
		return fmt.Errorf("解析 Dagster GraphQL 响应失败: %w", err)
	}
	if len(gr.Errors) > 0 {
		return fmt.Errorf("Dagster GraphQL 错误: %s", gr.Errors[0].Message)
	}
	if out != nil && len(gr.Data) > 0 {
		if err := json.Unmarshal(gr.Data, out); err != nil {
			return err
		}
	}
	return nil
}

type RepoMetadata struct {
	ReleaseID  string            `json:"releaseId"`
	ReleaseIDs map[string]string `json:"releaseIds"`
	TaskCount  int               `json:"taskCount"`
	LoadStatus string            `json:"loadStatus"`
	Error      string            `json:"error,omitempty"`
}

func (c *Client) HealthCheck(ctx context.Context) error {
	var res struct {
		Version string `json:"version"`
	}
	return c.Do(ctx, `query { version }`, nil, &res)
}

func (c *Client) ReloadRepositoryLocation(ctx context.Context) (RepoMetadata, error) {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		var res struct {
			Reload struct {
				Typename string `json:"__typename"`
				Message  string `json:"message"`
				Name     string `json:"name"`
			} `json:"reloadRepositoryLocation"`
		}
		err := c.Do(ctx, `
			mutation Reload($locationName: String!) {
				reloadRepositoryLocation(repositoryLocationName: $locationName) {
					__typename
					... on WorkspaceLocationEntry { name }
					... on ReloadNotSupported { message }
					... on RepositoryLocationNotFound { message }
					... on PythonError { message }
				}
			}
		`, map[string]any{"locationName": c.LocationName}, &res)
		if err != nil {
			lastErr = err
		} else if res.Reload.Typename == "WorkspaceLocationEntry" {
			meta, merr := c.GetLoadedMetadata(ctx)
			if merr == nil {
				return meta, nil
			}
			lastErr = merr
		} else {
			lastErr = fmt.Errorf("Dagster 重载失败 (%s): %s", res.Reload.Typename, res.Reload.Message)
		}
		// Retry only transient cold-start gRPC unavailability.
		msg := lastErr.Error()
		if !strings.Contains(msg, "UNAVAILABLE") && !strings.Contains(msg, "DagsterUserCodeUnreachableError") && !strings.Contains(msg, "Connection refused") {
			return RepoMetadata{}, lastErr
		}
		select {
		case <-ctx.Done():
			return RepoMetadata{}, ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 500 * time.Millisecond):
		}
	}
	return RepoMetadata{}, lastErr
}

func (c *Client) GetLoadedMetadata(ctx context.Context) (RepoMetadata, error) {
	var res struct {
		Workspace struct {
			Typename        string `json:"__typename"`
			LocationEntries []struct {
				Name       string `json:"name"`
				LoadStatus string `json:"loadStatus"`
				Location   struct {
					Typename     string `json:"__typename"`
					Message      string `json:"message"`
					Repositories []struct {
						Name            string `json:"name"`
						DisplayMetadata []struct {
							Key   string `json:"key"`
							Value string `json:"value"`
						} `json:"displayMetadata"`
						AssetNodes []struct {
							AssetKey struct {
								Path []string `json:"path"`
							} `json:"assetKey"`
							MetadataEntries []struct {
								Label string `json:"label"`
								Text  string `json:"text"`
							} `json:"metadataEntries"`
						} `json:"assetNodes"`
					} `json:"repositories"`
				} `json:"locationOrLoadError"`
			} `json:"locationEntries"`
		} `json:"workspaceOrError"`
	}
	err := c.Do(ctx, `
		query {
			workspaceOrError {
				__typename
				... on Workspace {
					locationEntries {
						name
						loadStatus
						locationOrLoadError {
							__typename
							... on PythonError { message }
							... on RepositoryLocation {
								repositories {
									name
									displayMetadata { key value }
									assetNodes {
										assetKey { path }
										metadataEntries {
											label
											... on TextMetadataEntry { text }
										}
									}
								}
							}
						}
					}
				}
			}
		}
	`, nil, &res)
	if err != nil {
		return RepoMetadata{}, err
	}
	meta := RepoMetadata{ReleaseIDs: map[string]string{}}
	for _, entry := range res.Workspace.LocationEntries {
		if entry.Name != c.LocationName {
			continue
		}
		meta.LoadStatus = entry.LoadStatus
		if entry.Location.Typename == "PythonError" {
			meta.Error = entry.Location.Message
			return meta, fmt.Errorf("Dagster code location 加载异常: %s", entry.Location.Message)
		}
		for _, repo := range entry.Location.Repositories {
			meta.TaskCount += len(repo.AssetNodes)
			for _, m := range repo.DisplayMetadata {
				if m.Key == "ads_release_id" && m.Value != "" {
					meta.ReleaseID = m.Value
				}
			}
			for _, node := range repo.AssetNodes {
				var wsID, relID string
				for _, me := range node.MetadataEntries {
					switch me.Label {
					case "ads_workspace_id":
						wsID = me.Text
					case "ads_release_id":
						relID = me.Text
					}
				}
				if wsID != "" && relID != "" {
					meta.ReleaseIDs[wsID] = relID
					if meta.ReleaseID == "" {
						meta.ReleaseID = relID
					}
				}
			}
		}
		return meta, nil
	}
	return meta, fmt.Errorf("未找到 Dagster code location: %s", c.LocationName)
}

func (c *Client) ListSchedules(ctx context.Context) (map[string]string, error) {
	var res struct {
		Schedules struct {
			Results []struct {
				Name          string `json:"name"`
				ScheduleState struct {
					Status string `json:"status"`
				} `json:"scheduleState"`
			} `json:"results"`
		} `json:"schedulesOrError"`
	}
	err := c.Do(ctx, `
		query ListScheds($loc: String!) {
			schedulesOrError(repositorySelector: {repositoryLocationName: $loc, repositoryName: "__repository__"}) {
				... on Schedules {
					results {
						name
						scheduleState { status }
					}
				}
			}
		}
	`, map[string]any{"loc": c.LocationName}, &res)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, s := range res.Schedules.Results {
		out[s.Name] = s.ScheduleState.Status
	}
	return out, nil
}

func (c *Client) StartSchedule(ctx context.Context, scheduleName string) error {
	var res struct {
		Start struct {
			Typename string `json:"__typename"`
			Message  string `json:"message"`
		} `json:"startSchedule"`
	}
	err := c.Do(ctx, `
		mutation StartSched($loc: String!, $name: String!) {
			startSchedule(scheduleSelector: {repositoryLocationName: $loc, repositoryName: "__repository__", scheduleName: $name}) {
				__typename
				... on PythonError { message }
				... on ScheduleNotFoundError { message }
				... on UnauthorizedError { message }
			}
		}
	`, map[string]any{"loc": c.LocationName, "name": scheduleName}, &res)
	if err != nil {
		return err
	}
	if res.Start.Typename != "ScheduleStateResult" {
		return fmt.Errorf("启动调度 %s 失败 (%s): %s", scheduleName, res.Start.Typename, res.Start.Message)
	}
	return nil
}

func (c *Client) StopSchedule(ctx context.Context, scheduleName string) error {
	// StopSchedule requires the instigation origin/selector ID via scheduleStates or repository selector.
	var res struct {
		Schedules struct {
			Results []struct {
				ID   string `json:"id"`
				Name string `json:"name"`
				State struct {
					ID     string `json:"id"`
					Status string `json:"status"`
				} `json:"scheduleState"`
			} `json:"results"`
		} `json:"schedulesOrError"`
	}
	if err := c.Do(ctx, `
		query FindSched($loc: String!) {
			schedulesOrError(repositorySelector: {repositoryLocationName: $loc, repositoryName: "__repository__"}) {
				... on Schedules {
					results { id name scheduleState { id status } }
				}
			}
		}
	`, map[string]any{"loc": c.LocationName}, &res); err != nil {
		return err
	}
	var stateID string
	for _, s := range res.Schedules.Results {
		if s.Name == scheduleName {
			if s.State.Status == "STOPPED" {
				return nil
			}
			stateID = s.State.ID
			break
		}
	}
	if stateID == "" {
		return nil
	}
	var stopRes struct {
		Stop struct {
			Typename string `json:"__typename"`
			Message  string `json:"message"`
		} `json:"stopRunningSchedule"`
	}
	err := c.Do(ctx, `
		mutation StopSched($id: String!) {
			stopRunningSchedule(id: $id) {
				__typename
				... on PythonError { message }
				... on UnauthorizedError { message }
			}
		}
	`, map[string]any{"id": stateID}, &stopRes)
	if err != nil {
		return err
	}
	if stopRes.Stop.Typename != "ScheduleStateResult" {
		return fmt.Errorf("暂停调度 %s 失败 (%s): %s", scheduleName, stopRes.Stop.Typename, stopRes.Stop.Message)
	}
	return nil
}

type LaunchRunInput struct {
	JobName        string
	AssetKeys      [][]string
	Tags           map[string]string
	RunConfigJSON  map[string]any
}

func (c *Client) LaunchRun(ctx context.Context, in LaunchRunInput) (string, error) {
	tags := make([]map[string]string, 0, len(in.Tags))
	for k, v := range in.Tags {
		tags = append(tags, map[string]string{"key": k, "value": v})
	}
	selector := map[string]any{
		"repositoryLocationName": c.LocationName,
		"repositoryName":         "__repository__",
		"jobName":                in.JobName,
	}
	if len(in.AssetKeys) > 0 {
		sel := make([]map[string]any, 0, len(in.AssetKeys))
		for _, path := range in.AssetKeys {
			sel = append(sel, map[string]any{"path": path})
		}
		selector["assetSelection"] = sel
	}
	params := map[string]any{
		"selector": selector,
		"executionMetadata": map[string]any{
			"tags": tags,
		},
	}
	if len(in.RunConfigJSON) > 0 {
		params["runConfigData"] = in.RunConfigJSON
	}
	var res struct {
		Launch struct {
			Typename string `json:"__typename"`
			Message  string `json:"message"`
			Run      struct {
				RunID  string `json:"runId"`
				Status string `json:"status"`
			} `json:"run"`
		} `json:"launchRun"`
	}
	err := c.Do(ctx, `
		mutation Launch($params: ExecutionParams!) {
			launchRun(executionParams: $params) {
				__typename
				... on LaunchRunSuccess {
					run { runId status }
				}
				... on PythonError { message }
				... on RunConfigValidationInvalid { errors { message } }
				... on InvalidStepError { invalidStepKey }
				... on InvalidOutputError { invalidOutputName }
				... on PipelineNotFoundError { message }
				... on ConflictingExecutionParamsError { message }
				... on PresetNotFoundError { message }
				... on UnauthorizedError { message }
			}
		}
	`, map[string]any{"params": params}, &res)
	if err != nil {
		return "", err
	}
	if res.Launch.Typename != "LaunchRunSuccess" {
		return "", fmt.Errorf("Dagster 启动运行失败 (%s): %s", res.Launch.Typename, res.Launch.Message)
	}
	return res.Launch.Run.RunID, nil
}

type DagsterRunSummary struct {
	RunID     string            `json:"runId"`
	Status    string            `json:"status"`
	JobName   string            `json:"jobName"`
	Tags      map[string]string `json:"tags"`
	StartTime float64           `json:"startTime,omitempty"`
	EndTime   float64           `json:"endTime,omitempty"`
}

func (c *Client) GetRun(ctx context.Context, runID string) (DagsterRunSummary, error) {
	var res struct {
		Run struct {
			Typename  string  `json:"__typename"`
			Message   string  `json:"message"`
			RunID     string  `json:"runId"`
			Status    string  `json:"status"`
			JobName   string  `json:"jobName"`
			StartTime float64 `json:"startTime"`
			EndTime   float64 `json:"endTime"`
			Tags      []struct {
				Key   string `json:"key"`
				Value string `json:"value"`
			} `json:"tags"`
		} `json:"runOrError"`
	}
	err := c.Do(ctx, `
		query GetRun($id: ID!) {
			runOrError(runId: $id) {
				__typename
				... on Run {
					runId status jobName startTime endTime
					tags { key value }
				}
				... on RunNotFoundError { message }
				... on PythonError { message }
			}
		}
	`, map[string]any{"id": runID}, &res)
	if err != nil {
		return DagsterRunSummary{}, err
	}
	if res.Run.Typename != "Run" {
		return DagsterRunSummary{}, fmt.Errorf("获取 Dagster Run 失败 (%s): %s", res.Run.Typename, res.Run.Message)
	}
	tags := map[string]string{}
	for _, t := range res.Run.Tags {
		tags[t.Key] = t.Value
	}
	return DagsterRunSummary{
		RunID:     res.Run.RunID,
		Status:    res.Run.Status,
		JobName:   res.Run.JobName,
		Tags:      tags,
		StartTime: res.Run.StartTime,
		EndTime:   res.Run.EndTime,
	}, nil
}

func (c *Client) ListRunsByTag(ctx context.Context, tags map[string]string, limit int) ([]DagsterRunSummary, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	tlist := make([]map[string]string, 0, len(tags))
	for k, v := range tags {
		tlist = append(tlist, map[string]string{"key": k, "value": v})
	}
	var res struct {
		Runs struct {
			Results []struct {
				RunID     string  `json:"runId"`
				Status    string  `json:"status"`
				JobName   string  `json:"jobName"`
				StartTime float64 `json:"startTime"`
				EndTime   float64 `json:"endTime"`
				Tags      []struct {
					Key   string `json:"key"`
					Value string `json:"value"`
				} `json:"tags"`
			} `json:"results"`
		} `json:"runsOrError"`
	}
	err := c.Do(ctx, `
		query ListRuns($filter: RunsFilter, $limit: Int) {
			runsOrError(filter: $filter, limit: $limit) {
				... on Runs {
					results {
						runId status jobName startTime endTime
						tags { key value }
					}
				}
			}
		}
	`, map[string]any{"filter": map[string]any{"tags": tlist}, "limit": limit}, &res)
	if err != nil {
		return nil, err
	}
	out := make([]DagsterRunSummary, 0, len(res.Runs.Results))
	for _, r := range res.Runs.Results {
		tm := map[string]string{}
		for _, t := range r.Tags {
			tm[t.Key] = t.Value
		}
		out = append(out, DagsterRunSummary{
			RunID: r.RunID, Status: r.Status, JobName: r.JobName, Tags: tm, StartTime: r.StartTime, EndTime: r.EndTime,
		})
	}
	return out, nil
}

func (c *Client) GetRunLogs(ctx context.Context, runID string, limit int) ([]map[string]any, error) {
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	var res struct {
		Logs struct {
			Events []struct {
				Typename  string `json:"__typename"`
				Message   string `json:"message"`
				Level     string `json:"level"`
				Timestamp string `json:"timestamp"`
				StepKey   string `json:"stepKey"`
			} `json:"events"`
		} `json:"logsForRun"`
	}
	err := c.Do(ctx, `
		query RunLogs($id: ID!, $limit: Int) {
			logsForRun(runId: $id, limit: $limit) {
				... on EventConnection {
					events {
						__typename
						... on MessageEvent {
							message
							level
							timestamp
							stepKey
						}
					}
				}
			}
		}
	`, map[string]any{"id": runID, "limit": limit}, &res)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(res.Logs.Events))
	for _, ev := range res.Logs.Events {
		out = append(out, map[string]any{
			"type":      ev.Typename,
			"message":   ev.Message,
			"level":     ev.Level,
			"timestamp": ev.Timestamp,
			"stepKey":   ev.StepKey,
		})
	}
	return out, nil
}

func (c *Client) TerminateRun(ctx context.Context, runID string) error {
	var res struct {
		Terminate struct {
			Typename string `json:"__typename"`
			Message  string `json:"message"`
		} `json:"terminateRun"`
	}
	err := c.Do(ctx, `
		mutation Term($id: String!) {
			terminateRun(runId: $id) {
				__typename
				... on TerminateRunFailure { message }
				... on RunNotFoundError { message }
				... on PythonError { message }
			}
		}
	`, map[string]any{"id": runID}, &res)
	if err != nil {
		return err
	}
	if res.Terminate.Typename != "TerminateRunSuccess" {
		return fmt.Errorf("终止 Dagster Run 失败 (%s): %s", res.Terminate.Typename, res.Terminate.Message)
	}
	return nil
}

func (c *Client) RetryRun(ctx context.Context, parentRunID string) (string, error) {
	var res struct {
		Launch struct {
			Typename string `json:"__typename"`
			Message  string `json:"message"`
			Run      struct {
				RunID string `json:"runId"`
			} `json:"run"`
		} `json:"launchPipelineReexecution"`
	}
	err := c.Do(ctx, `
		mutation Retry($params: ReexecutionParams!) {
			launchPipelineReexecution(reexecutionParams: $params) {
				__typename
				... on LaunchRunSuccess { run { runId } }
				... on PythonError { message }
				... on ConflictingExecutionParamsError { message }
				... on RunConfigValidationInvalid { errors { message } }
				... on UnauthorizedError { message }
			}
		}
	`, map[string]any{"params": map[string]any{"parentRunId": parentRunID, "strategy": "FROM_FAILURE"}}, &res)
	if err != nil {
		return "", err
	}
	if res.Launch.Typename != "LaunchRunSuccess" {
		return "", fmt.Errorf("Dagster 重试失败 (%s): %s", res.Launch.Typename, res.Launch.Message)
	}
	return res.Launch.Run.RunID, nil
}
