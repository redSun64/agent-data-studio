const pp=require("puppeteer");
(async()=>{
 const b=await pp.launch({executablePath:process.env.CHROME_PATH,args:["--no-sandbox","--disable-dev-shm-usage"]});
 const page=await b.newPage(),base=process.argv[2];
 await page.setViewport({width:1440,height:1000});
 const text=()=>page.evaluate(()=>document.body.innerText);
 const click=async label=>{const btn=await page.evaluateHandle(s=>Array.from(document.querySelectorAll('button')).find(b=>b.innerText.includes(s)),label);await btn.asElement().click()};
 const see=s=>page.waitForFunction(x=>document.body.innerText.includes(x),{timeout:10000},s)
 try {
 const assets=await (await fetch(base+"/api/workspaces/default/assets")).json();
 const asset=assets.assets.find(a=>a.name==="review_b");
 if(!asset) throw Error("missing B "+JSON.stringify(assets).slice(0,80));
 const link=base+"/?ws=default&page=catalog&focus="+asset.id;
 await page.goto(link);await see("当前正式");await see("最近完成");
 console.log(await text());
 await click("字段结构");await see("amount");console.log("schema",await text());
 await click("血缘与服务");await see("review_a");await see("review_c");console.log("lineage",await text());
 await click("最近日志");await see("最近执行日志");console.log("log",(await text()).slice(-600));await page.keyboard.press("Escape");
 await new Promise(r=>setTimeout(r,500));await click("跳转模型");await page.waitForFunction(()=>location.search.includes("page=models"));console.log("model",page.url());
 await page.goto(link);await see("调度实例");await click("调度实例");await page.waitForFunction(()=>location.search.includes("page=runs"));console.log("ops",page.url());console.log("PASS assets");
 }catch(e){console.error(e,(await text()).slice(-540));process.exitCode=1}finally{await b.close()}
})();