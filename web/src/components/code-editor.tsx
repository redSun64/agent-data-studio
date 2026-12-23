import Editor from "@monaco-editor/react";
import { loader } from "@monaco-editor/react";
import { useTheme } from "@/lib/theme";

loader.config({ paths: { vs: "/vs" } });

interface CodeEditorProps {
  onWrapReady?: (wrap: (name: string) => void) => void;
  onReady?: (insert: (text: string) => void) => void;
  value: string;
  onChange?: (val: string) => void;
  language?: "sql" | "yaml" | "json" | "html" | "plaintext";
  height?: string | number;
  readOnly?: boolean;
  wordWrap?: "on" | "off";
}

export function CodeEditor({
  value,
  onChange,
  language = "sql",
  onReady,
  onWrapReady,
  height = 240,
  readOnly = false,
  wordWrap = "on",
}: CodeEditorProps) {
  const { resolvedTheme } = useTheme();
  return (
    <div className="min-w-0 overflow-hidden rounded-md border bg-background">
      <Editor
        height={height}
        onMount={(editor) => {
          onWrapReady?.((name) => {
            const range = editor.getSelection();
            if (!range) return;
            const selected = editor.getModel()?.getValueInRange(range);
            const clause = selected || "AND " + name + " = :" + name;
            const text = "{{if ." + name + "}} " + clause + " {{end}}";
            editor.executeEdits("conditional", [{ range, text, forceMoveMarkers: true }]);
            editor.focus();
          });
          onReady?.((text) => {
            const range = editor.getSelection();
            if (range) editor.executeEdits("catalog", [{ range, text, forceMoveMarkers: true }]);
            editor.focus();
          });
        }}
        language={language}
        theme={resolvedTheme === "dark" ? "vs-dark" : "light"}
        value={value}
        onChange={(v) => onChange?.(v ?? "")}
        options={{
          readOnly,
          minimap: { enabled: false },
          stickyScroll: { enabled: false },
          fontSize: 13,
          fontFamily: '"JetBrains Mono Variable", "JetBrains Mono", "MiSans VF", monospace',
          lineNumbersMinChars: 3,
          scrollBeyondLastLine: false,
          wordWrap,
          padding: { top: 10, bottom: 10 },
          renderLineHighlight: readOnly ? "none" : "line",
          tabSize: 2,
          automaticLayout: true,
        }}
      />
    </div>
  );
}
