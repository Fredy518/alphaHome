import fs from "node:fs/promises";
import {FileBlob,SpreadsheetFile,Workbook} from "@oai/artifact-tool";
import assert from "node:assert/strict";
const output=process.argv[2]??"outputs/01a2a215-ec0b-7c20-8704-ff99d48b5229";
const {rows,checks,derived,history,rollover,ftm,revision}=JSON.parse(await fs.readFile(output+"/Wind实测目录.json","utf8"));
const file=output+"/Wind数据目录.xlsx";
const wb=Workbook.create({defaultFont:"Helvetica Neue"});
const sheet=wb.worksheets.add("实测目录");
const audit=wb.worksheets.add("交叉核对");
const indices=wb.worksheets.add("指数专题");
const hist=wb.worksheets.add("历史有效性");
const roll=wb.worksheets.add("FY1切换");
const ft=wb.worksheets.add("FTM核验");
const raw=wb.worksheets.add("FTM样本");
const rev=wb.worksheets.add("盈利修正");
const series=wb.worksheets.add("本地修正序列");
const font="Helvetica Neue";
function table(s,headers,values,widths,id,height){
  const n=values.length+1, m=headers.length;
  const region=s.getRangeByIndexes(0,0,n,m);
  region.values=[headers,...values];
  const obj=s.tables.add(region,true,id);
  obj.showFilterButton=true;
  obj.style="TableStyleLight9";
  region.format.font={name:font,size:10,color:"#203D51"};
  region.format.rowHeight=height;
  region.format.verticalAlignment="center";
  region.format.wrapText=true;
  widths.forEach((w,i)=>s.getRangeByIndexes(0,i,n,1).format.columnWidth=w);
  const h=s.getRangeByIndexes(0,0,1,m);
  h.format.fill="#D4EAE8";
  h.format.font={name:font,bold:true,size:10,color:"#104C50"};
  h.format.horizontalAlignment="center";
  h.format.rowHeight=26;
  s.freezePanes.freezeRows(1);
  return n;
}
function sample(x){
  if(typeof x==="string"&&x.length>80)return x.slice(0,74)+"…（节选）";
  if(typeof x==="string"&&/^[=+@]/.test(x))return "'"+x;
  return x??null;
}
const n=table(sheet,["状态","研究类别","查询项目","Wind 字段","样本代码","接口","原始值或末值","单位","查询日期或区间","口径及限制","Python 示例","Excel 公式文本","实测日","实测批次"],
rows.map(r=>[r.status,r.category,r.title,r.field,r.code,r.api,sample(r.sample),r.unit,r.period,r.note,r.python||"仅探测 Excel 公式",r.formula?"'"+r.formula:"EDB 需配合单元格批注",new Date(r.tested+"T00:00:00Z"),r.batch||"首轮"]),
[14,22,26,37,19,20,44,21,28,54,78,76,18,16],"WindObservations",51);
sheet.getRange("G2:G"+n).format.horizontalAlignment="right";
sheet.getRange("G2:G"+n).setNumberFormat("#,##0.00######;-#,##0.00######;0");
sheet.getRange("M2:M"+n).setNumberFormat("yyyy-mm-dd");
const a=sheet.getRange("A2:A"+n);
a.format.horizontalAlignment="center";
for(const [text,fill,color] of [["需复核","#FFF2D8","#864C08"],["报错","#FCEDEB","#943E37"],["空白","#F1F3F6","#526675"]]){
a.conditionalFormats.addCustom('=$A2="'+text+'"',{fill,font:{color,bold:true}});
}
const k=table(audit,["核对项目","实测值","对照值","绝对差","容许绝对差","核对结论","复算依据"],checks.map(c=>[c.name,c.result,c.control,null,c.tolerance,null,c.note]),[31,18,18,17,16,14,62],"WindChecks",38);
audit.getRange("D2:D"+k).formulas=checks.map((_,i)=>["=ABS(B"+(i+2)+"-C"+(i+2)+")"]);
audit.getRange("F2:F"+k).formulas=checks.map((_,i)=>['=IF(D'+(i+2)+'<=E'+(i+2)+',"一致","有差异")']);
audit.getRange("B2:C"+k).setNumberFormat("0.00000000");
audit.getRange("D2:E"+k).setNumberFormat("0.00E+00");
audit.getRange("B2:E"+k).format.horizontalAlignment="right";
audit.getRange("F2:F"+k).conditionalFormats.addCustom('=$F2="有差异"',{fill:"#FFF0DE",font:{bold:true,color:"#873700"}});
audit.getRange("F2:F"+k).format.horizontalAlignment="center";
const m=table(indices,["指数","代码","本地计算项目","结果","基准值","比较值","计算口径","基准字段","基准日期","比较字段","比较日期"],
derived.map(r=>[r.index_name,r.code,r.name,null,null,null,r.note,r.base.field,r.base.date,r.end.field,r.end.date]),
[23,17,25,15,24,24,46,26,16,26,16],"IndexRatios",52);
const col=c=>"'实测目录'!$"+c+"$2:$"+c+"$"+n;
function pick(i,f,d){
 return "=SUMIFS("+col("G")+","+col("E")+",$B"+i+","+col("D")+","+f+i+","+col("I")+","+d+i+","+col("F")+', "WSS")';
}
indices.getRange("D2:F"+m).formulas=derived.map((_,j)=>["=F"+(j+2)+"/E"+(j+2)+"-1",pick(j+2,"H","I"),pick(j+2,"J","K")]);
indices.getRange("D2:D"+m).setNumberFormat("0.0000%;[Red](0.0000%);0.0000%");
indices.getRange("D2:D"+m).format.fill="#E0F3EE";
indices.getRange("E2:F"+m).setNumberFormat("[>=1000000]#,##0;0.0000");
indices.getRange("D2:F"+m).format.horizontalAlignment="right";
const point=(code,date)=>history.observed.find(r=>r.code===code&&r.date===date);
const events=history.windows;
const count=table(hist,["指数","事件","期初","期末","FY1 利润变化","预测 PE 变化","期末 FY1 比期初 FY2","指数涨跌","回测判断","代码","期初净利润","期末净利润","期初 PE","期末 PE","期初 FY2 净利润","期初点位","期末点位"],
events.map(w=>[w.code==="000300.SH"?"沪深300":"申万食品饮料",w.event,w.start,w.end,null,null,null,null,w.note,w.code,null,null,null,null,null,point(w.code,w.start).close,point(w.code,w.end).close]),
[16,19,15,15,17,16,17,15,44,15,23,23,14,14,23,15,15],"HistoryWindows",52);
function source(i,f,d){
 return "=SUMIFS("+col("G")+","+col("E")+",$J"+i+","+col("D")+',"' + f+'",'+col("I")+","+d+i+","+col("F")+', "WSS")';
}
for (const [j,w] of events.entries()){
 const i=j+2;
 hist.getRange("K"+i+":L"+i).formulas=[[source(i,"west_netprofit_fy1","C"),source(i,"west_netprofit_fy1","D")]];
 hist.getRange("E"+i).formulas=[["=L"+i+"/K"+i+"-1"]];
 hist.getRange("H"+i).formulas=[["=Q"+i+"/P"+i+"-1"]];
 if(w.pe_change!==null){
  hist.getRange("M"+i+":N"+i).formulas=[[source(i,"estpe_fy1","C"),source(i,"estpe_fy1","D")]];
  hist.getRange("F"+i).formulas=[["=N"+i+"/M"+i+"-1"]];
 }
 if(w.prior_fy2!==null){
  hist.getRange("O"+i).formulas=[[source(i,"west_netprofit_fy2","C")]];
  hist.getRange("G"+i).formulas=[["=L"+i+"/O"+i+"-1"]];
 }
}
hist.getRange("E2:H"+count).setNumberFormat("0.00000%;[Red](0.00000%);0.00000%");
hist.getRange("K2:L"+count).setNumberFormat("#,##0");
hist.getRange("O2:O"+count).setNumberFormat("#,##0");
hist.getRange("M2:N"+count).setNumberFormat("0.0000");
hist.getRange("P2:Q"+count).setNumberFormat("#,##0.0000");
hist.getRange("E2:E"+count).format.fill="#E0F3EE";
hist.getRange("G4:G5").format.fill="#FFF2D8";
const val=v=>(100*v).toFixed(5)+"%";
const explain=[
 ["适用范围",history.verdict],
 ["跨年", "FY1 未在首个交易日明显接续上年末 FY2。固定财年分析应另核实际覆盖年度。空白表示本轮未测。"],
 ["沪深300", "12 月 15 日预测 PE × FY1 利润与新成分总市值偏差为 "+val(history.csi.gap_new)+"，按当日价格还原旧成分后为 "+val(history.csi.gap_old)+"。"],
 ...history.sw.map(w=>[w.end,"隐含市值变动 "+(w.actual/1e8).toFixed(2)+" 亿元。若保留万辰集团为 "+(w.fixed/1e8).toFixed(2)+" 亿元，若当日移出为 "+(w.excluded/1e8).toFixed(2)+" 亿元。"]),
 ["样本限制",history.method],
 ["使用建议","对齐财年、样本及预测覆盖。做不到时，剔除跨调样的比较窗口做敏感性检查。滞后一天不能消除回填。"],
 ["数据来源",history.as_of+" 回查。"+history.sources+"利润按元列示，PE 单位为倍。"]
];
for(const [j,[label,desc]] of explain.entries()){
 const i=10+j;
 const band=hist.getRange("A"+i+":I"+i);
 hist.getRange("B"+i+":I"+i).merge();
 hist.getRange("A"+i).values=[[label]];hist.getRange("B"+i).values=[[desc]];
 band.format.font={name:font,size:10,color:"#203D51"};
 band.format.wrapText=true;band.format.rowHeight=34;band.format.verticalAlignment="center";
 band.format.fill=j%2===0?"#EEF6F5":"#F6F8FA";
 hist.getRange("A"+i).format.font={name:font,size:10,bold:true,color:"#08665C"};
}
const win=rollover.windows,pts=rollover.points;
const rollEnd=table(roll,["指数","年度","节前","节后","利润直接比较","利润换年对齐","PE 直接比较","PE 换年对齐","上年实绩（亿元）","代码","节前 FY1（元）","节前 FY2（元）","节后 FY1（元）","节前 PE1","节前 PE2","节后 PE1","节前 FY1 比实绩","节前 FY2 比实绩"],
win.map(w=>[w.name,w.year,w.before,w.after,null,null,null,null,w.actual/1e8,w.code,...Array(8).fill(null)]),
[17,17,16,16,17,18,17,17,21,16,24,24,24,14,14,14,20,20],"AnnualRoll",33);
const pctFormat="0.000%;[Red](0.000%);0.000%";
for(const [j,w] of win.entries()){
 const i=j+2;
 roll.getRange("K"+i+":M"+i).formulas=[[source(i,"west_netprofit_fy1","C"),source(i,"west_netprofit_fy2","C"),source(i,"west_netprofit_fy1","D")]];
 roll.getRange("E"+i+":F"+i).formulas=[["=M"+i+"/K"+i+"-1","=M"+i+"/L"+i+"-1"]];
 roll.getRange("Q"+i+":R"+i).formulas=[["=K"+i+"/(I"+i+"*100000000)-1","=L"+i+"/(I"+i+"*100000000)-1"]];
 if(w.pe_direct!=null){
  roll.getRange("N"+i+":P"+i).formulas=[[source(i,"estpe_fy1","C"),source(i,"estpe_fy2","C"),source(i,"estpe_fy1","D")]];
  roll.getRange("G"+i+":H"+i).formulas=[["=P"+i+"/N"+i+"-1","=P"+i+"/O"+i+"-1"]];
 }
}
roll.getRange("E2:H"+rollEnd).setNumberFormat(pctFormat);
roll.getRange("Q2:R"+rollEnd).setNumberFormat(pctFormat);
roll.getRange("I2:I"+rollEnd).setNumberFormat("#,##0.00");
roll.getRange("K2:M"+rollEnd).setNumberFormat("#,##0");
roll.getRange("N2:P"+rollEnd).setNumberFormat("0.0000");
roll.getRange("F2:F5").format.fill="#DFF2EF";roll.getRange("H4:H5").format.fill="#DFF2EF";
const pointTable=roll.getRange("A9:J21");
pointTable.values=[["交易日","指数","已披露","有披露日期","本地名单","FY1 利润（亿元）","FY2 利润（亿元）","FY1 PE","FY2 PE","代码"],...pts.map(p=>[p.day,p.name,p.reported,p.dated,p.members,null,null,null,null,p.code])];
const rollPoints=roll.tables.add(pointTable,true,"DisclosureDates");
rollPoints.style="TableStyleLight9";rollPoints.showFilterButton=true;
pointTable.format.font={name:font,size:10,color:"#203D51"};
pointTable.format.rowHeight=23;pointTable.format.verticalAlignment="center";
roll.getRange("A9:J9").format.fill="#D4EAE8";
roll.getRange("A9:J9").format.font={name:font,size:10,bold:true,color:"#104C50"};
roll.getRange("A9:J9").format.wrapText=true;roll.getRange("A9:J9").format.rowHeight=32;
roll.getRange("F10:G21").setNumberFormat("#,##0.00");
roll.getRange("H10:I21").setNumberFormat("0.0000");
for(const [j,p] of pts.entries()){
 const i=10+j;
 for(const [letter,key,field,scale] of [["F","np1","west_netprofit_fy1","/100000000"],["G","np2","west_netprofit_fy2","/100000000"],["H","pe1","estpe_fy1",""],["I","pe2","estpe_fy2",""]]){
  if(p[key]!=null)roll.getRange(letter+i).formulas=[[source(i,field,"A")+scale]];
 }
}
for(const [i,label,s] of [[6,"主要结论",rollover.verdict],[7,"读表方法","直接比较用节后 FY1 除以节前 FY1 再减一，换年对齐改用节前 FY2 作分母。空白表示未取该项。"],[8,"回测处理",rollover.rule],[22,"适用边界",rollover.limit],[23,"披露进度","按本地名单统计至当日，缺少披露日期不能当作未披露。上年实绩为 4 月 30 日已核对公司的上年归母净利润合计。"],[24,"指标口径",rollover.method],[25,"实测来源",rollover.as_of+" 回查 24 个单值。未核实历史版本。Wind Excel WSS 与 "+rollover.source]]){
 const band=roll.getRange("A"+i+":J"+i);roll.getRange("B"+i+":J"+i).merge();
 roll.getRange("A"+i).values=[[label]];roll.getRange("B"+i).values=[[s]];
 band.format.fill=i%2===0?"#EEF6F5":"#F6F8FA";band.format.rowHeight=i===25?36:29;band.format.wrapText=true;
 band.format.verticalAlignment="center";band.format.font={name:font,size:10,color:"#203D51"};
 roll.getRange("A"+i).format.font={name:font,size:10,bold:true,color:"#08665C"};
}
// Offline snapshots are in 100 million yuan. The raw Wind sheet retains full yuan.
const yi=v=>v==null?null:v/1e8;
const rawN=table(raw,["指数","观测日","年度字段","年内日序","全年天数","次年权重","本年利润（亿元）","次年利润（亿元）","实测 FTM（亿元）","复算 FTM（亿元）","绝对差（元）","构造 PE","FY2 法 PE","本地市值法 PE","相对本地偏差","FY1 利润（亿元）","FY1 PE","FY2 利润（亿元）","FY2 PE","本地市值（亿元）","代码"],
ftm.points.map(p=>[p.name,p.date,p.pair,p.day,p.days,null,yi(p.near),yi(p.far),yi(p.ftm),null,null,null,null,null,null,yi(p.fy1),p.pe1,yi(p.fy2),p.pe2,yi(p.local_pe*p.ftm),p.code]),
[17,16,16,13,13,14,18,18,18,18,16,15,15,17,17,19,14,19,14,20,17],"FtmSamples",28);
raw.getRange("A1:U1").format.rowHeight=36;
function setFormula(s,c,f){s.getRange(c).formulas=[["="+f]]}
for(const [j,p] of ftm.points.entries()){
 const i=j+2;
 setFormula(raw,"F"+i,"D"+i+"/E"+i);
 if(p.fit!=null){
  setFormula(raw,"J"+i,"G"+i+"*(1-F"+i+")+H"+i+"*F"+i);
  setFormula(raw,"K"+i,"ABS(J"+i+"-I"+i+")*100000000");
 }
 if(p.pe!=null){
  setFormula(raw,"L"+i,"P"+i+"*Q"+i+"/I"+i);
  setFormula(raw,"O"+i,"L"+i+"/N"+i+"-1");
 }
 if(p.pe_alt!=null)setFormula(raw,"M"+i,"R"+i+"*S"+i+"/I"+i);
 setFormula(raw,"N"+i,"T"+i+"/I"+i);
}
raw.getRange("F2:F"+rawN).setNumberFormat("0.0000%");
raw.getRange("G2:J"+rawN).setNumberFormat("#,##0.000");
raw.getRange("K2:K"+rawN).setNumberFormat("0.000");
raw.getRange("L2:N"+rawN).setNumberFormat("0.0000");
raw.getRange("O2:O"+rawN).setNumberFormat("0.00000%;[Red](0.00000%);0.00000%");
raw.getRange("P2:T"+rawN).setNumberFormat("#,##0.0000");
raw.getRange("I2:I"+rawN).format.fill="#E8F2FA";
raw.getRange("L2:L"+rawN).format.fill="#DFF2EF";
const ftN=table(ft,["指数","期初","期末","FY1 利润变化","FTM 利润变化","时间贡献","剩余贡献","FY1 PE 变化","FTM PE 变化","本地 PE 变化","期初 FY1 利润","期末 FY1 利润","期初 FTM","期末 FTM","期初 FY1 PE","期末 FY1 PE","期初 FTM PE","期末 FTM PE","期初本地 PE","期末本地 PE","权重增量","期末本年利润","期末次年利润"],
ftm.windows.map(w=>[w.name,w.start,w.end,...Array(20).fill(null)]),
[17,16,16,16,16,15,15,16,16,16,...Array(13).fill(18)],"FtmWindows",32);
ft.getRange("A1:W1").format.rowHeight=36;
const sref=c=>"'FTM样本'!$"+c+"$2:$"+c+"$"+rawN;
for(const [j,w] of ftm.windows.entries()){
 const i=j+2;
 const get=(col,time)=>"SUMIFS("+sref(col)+","+sref("A")+",$A"+i+","+sref("B")+","+time+i+")";
 for(const [pre,post,col] of [["K","L","P"],["M","N","I"],["S","T","N"],...(w.pe_change==null?[]:[["O","P","Q"],["Q","R","L"]])]){
  setFormula(ft,pre+i,get(col,"B"));setFormula(ft,post+i,get(col,"C"));
 }
 for(const [col,end,start] of [["D","L","K"],["E","N","M"],["J","T","S"],...(w.pe_change==null?[]:[["H","P","O"],["I","R","Q"]])]){
  setFormula(ft,col+i,end+i+"/"+start+i+"-1");
 }
 if(w.time!=null){
  setFormula(ft,"U"+i,get("F","C")+(w.event==="跨年"?"":"-"+get("F","B")));
  setFormula(ft,"V"+i,get("G","C"));setFormula(ft,"W"+i,get("H","C"));
  setFormula(ft,"F"+i,"U"+i+"*(W"+i+"-V"+i+")/M"+i);
  setFormula(ft,"G"+i,"E"+i+"-F"+i);
 }
}
ft.getRange("D2:J"+ftN).setNumberFormat(pctFormat);
ft.getRange("K2:W"+ftN).setNumberFormat("#,##0.0000");
ft.getRange("U2:U"+ftN).setNumberFormat("0.0000%");
for(const c of ["E","I"])ft.getRange(c+"2:"+c+ftN).format.fill="#DFF2EF";
for(const [i,label,txt] of [
 [9,"回测判断",ftm.caution],
 [10,"利润插值",ftm.method],
 [11,"复算结果","17 个指数日期中，13 个有两年预测值，复算误差均小于 1 元。2024 年 7 月 1 日次年权重为 183/366。"],
 [12,"估值构造","同一指数、同一日的 FY1 PE × FY1 预测净利润 ÷ FTM 预测净利润。10 个时点可构造，4 个时点可用 FY2 交叉复算。"],
 [13,"分子选择","本地 PE 使用 AlphaDB 总市值除以 Wind 的 FTM 利润。申万食品饮料的市值口径有差异，分子不得混用。"],
 [14,"贡献分解","固定期末两个年度的预测值，只改变日历权重。12 月 31 日对新一年权重为 100%。剩余贡献包含覆盖和成分变化。"],
 [15,"范围与来源","本轮 23 条 WSS 单值，复用既有 WSS、WSD 和 AlphaDB 市值。2025 年报期缺少完整输入，空白处未计算。利润以亿元计，PE 以倍计。"]
]){
 const area=ft.getRange("A"+i+":J"+i);ft.getRange("B"+i+":J"+i).merge();
 ft.getRange("A"+i).values=[[label]];ft.getRange("B"+i).values=[[txt]];
 area.format.fill=i%2===0?"#EEF6F5":"#F6F8FA";area.format.rowHeight=34;
 area.format.wrapText=true;area.format.verticalAlignment="center";area.format.font={name:font,size:10,color:"#203D51"};
 ft.getRange("A"+i).format.font={name:font,size:10,bold:true,color:"#08665C"};
}
const controls=[...revision.monthly,...revision.local_events].map(w=>({...w,
 rate:w.matched[3].rate,breadth:w.matched[3].breadth,ex_time:w.raw-w.roll/w.np0,
 check:0}));
const nc=table(series,["指数","期末","本地原始变化","扣时间后","再固定股票","同机构修正率","至少 1 家","至少 5 家","入选股数","共同股数","调入数","调出数","上调股数","下调股数","修正广度","期初利润","期末利润","时间滚动额","调入贡献","调出贡献","覆盖进出净额","可比股变动额","匹配后期初","匹配后期末","可比股期初","分解差额","期初","频率","调入有预测","调出有预测"],
 controls.map((w,k)=>{const m=w.matched[3];return [w.name,w.end,null,null,null,null,w.matched[1].rate,w.matched[5].rate,m.n,w.common,w.in_count,w.out_count,m.up,m.down,null,w.np0,w.np1,w.roll,w.add,w.drop,w.coverage,w.stable,m.np0,m.np1,w.stable_base,null,w.start,k<revision.monthly.length?"月度":"事件",w.in_covered,w.out_covered]}),
 [17,15,16,14,16,17,14,14,12,12,11,11,12,12,14,...Array(11).fill(16),15,11,14,14],"LocalRevisions",27);
for(const [j] of controls.entries()){
 const i=j+2;
 for(const [col,f] of Object.entries({C:"Q@/P@-1",D:"(Q@-R@)/P@-1",E:"V@/Y@",F:"X@/W@-1",O:"(M@-N@)/I@",Z:"Q@-P@-R@-S@+T@-U@-V@"})){
  series.getRange(col+i).formulas=[["="+f.replaceAll("@",i)]];
 }
}
const finePct="0.0000%;[Red](0.0000%);0.0000%";
series.getRange("C2:H"+nc).setNumberFormat(finePct);
series.getRange("O2:O"+nc).setNumberFormat(finePct);
series.getRange("P2:Z"+nc).setNumberFormat("#,##0.0000;[Red](#,##0.0000);0.0000");
series.getRange("F2:F"+nc).format.fill="#DFF2EF";
series.getRange("AB"+(revision.monthly.length+2)+":AB"+nc).format.fill="#FFF2D8";
const nr=table(rev,["指数","期初","期末","原始 FTM","时间贡献","扣时间后","共同成分变化","Wind 处理依据","本地同机构","期初 FTM","期末 FTM","期末本年","期末次年","期初权重","期末权重","期末调入股","期初移出股","期末年度"],
 revision.windows.map(w=>[w.name,w.start,w.end,null,null,null,null,w.policy,null,yi(w.f0),yi(w.f1),yi(w.near),yi(w.far),w.w0,w.w1,yi(w.added),yi(w.removed),w.pair]),
 [17,15,15,14,14,14,17,26,16,16,16,16,16,14,14,16,16,14],"RevisionWindows",36);
const lr=c=>"'本地修正序列'!$"+c+"$2:$"+c+"$"+nc;
for(const [j,w] of revision.windows.entries()){
 const i=j+2;
 const expr={D:"K@/J@-1",E:"(O@-N@)*(M@-L@)/J@",F:"D@-E@",I:"SUMIFS("+lr("F")+","+lr("A")+",A@,"+lr("AA")+",B@,"+lr("B")+",C@)"};
 if(w.common_rate!=null)expr.G="(K@-E@*J@-P@)/(J@-Q@)-1";
 for(const [col,f] of Object.entries(expr))rev.getRange(col+i).formulas=[["="+f.replaceAll("@",i)]];
}
for(const range of ["D2:G","I2:I","N2:O"])rev.getRange(range+nr).setNumberFormat(finePct);
for(const range of ["J2:M","P2:Q"])rev.getRange(range+nr).setNumberFormat("#,##0.0000");
rev.getRange("G2:G"+nr).format.fill="#DFF2EF";
rev.getRange("I2:I"+nr).format.fill="#EDF3FB";
for(const [i,label,txt] of [
 [10,"回测建议","优先参考「本地修正序列」F 列三家共同机构口径，AB 列筛选月度。Wind 只作事件对照，缺少成分贡献时留空。"],
 [11,"Wind 口径",revision.method],
 [12,"移出假设","3 月 5 日行业归属发生变化。假设指数 3 月 6 日才移出万辰，扣掉前一期万辰预测利润。两日有错位风险，正式筛选时都留空。"],
 [13,"成分与覆盖","上表左侧为 Wind，I 列单列本地对照。沪深 300 调样本地仅覆盖调入股 10/11 和调出股 11/11，不能替代 Wind 数据。"],
 [14,"本地口径",revision.rule],
 [15,"本地样本","2022 年 1 月至 2026 年 10 月共 116 个指数月，另附 10 个事件窗口。C 至 F 列依次为原始、扣时间、再固定股票和再固定机构。G、H 列用于检查覆盖门槛。"],
 [16,"单位","金额均为亿元，权重指期末所用次年预测的权重。可比股为连续在样且两期有预测的股票。修正广度为上调股数减下调股数，再除以入选股数。"],
 [17,"数据来源","Wind Excel 仅补取 11 个 WSS 单值。AlphaDB 本地研报和历史成分独立重建。正负相反的月份数比较不含零值。"],
 [18,"回测边界",revision.limit]
]){
 const area=rev.getRange("A"+i+":I"+i);rev.getRange("B"+i+":I"+i).merge();
 rev.getRange("A"+i).values=[[label]];rev.getRange("B"+i).values=[[txt]];
 area.format.fill=i%2===0?"#EEF6F5":"#F6F8FA";area.format.rowHeight=36;
 area.format.wrapText=true;area.format.verticalAlignment="center";area.format.font={name:font,size:10,color:"#203D51"};
 rev.getRange("A"+i).format.font={name:font,size:10,bold:true,color:"#08665C"};
}
wb.recalculate();
const out=await SpreadsheetFile.exportXlsx(wb);
await out.save(file);
const again=await SpreadsheetFile.importXlsx(await FileBlob.load(file));
const main=again.worksheets.getItemAt(0);
assert.equal(main.name,"实测目录");
assert.equal(main.getRange("A2:A"+n).values.length,rows.length);
for(let i=0;i<rows.length;i++){
 let v=main.getCell(i+1,3).values[0][0];
 assert.equal(v,rows[i].field);
}
const local=again.worksheets.getItemAt(2);
const auditHistory=again.worksheets.getItemAt(3);
const yearCheck=again.worksheets.getItemAt(4);
const fyImage=await again.render({sheetName:yearCheck.name,range:"A1:J25",scale:1,format:"png"});
await fs.writeFile(new URL("fyroll.png",import.meta.url),new Uint8Array(await fyImage.arrayBuffer()));
const eventPreview=await again.render({sheetName:auditHistory.name,range:"A1:I17",scale:1,format:"png"});
await fs.writeFile(new URL("history.png",import.meta.url),new Uint8Array(await eventPreview.arrayBuffer()));
for(const s of [main,again.worksheets.getItemAt(1),local]){
 const check=await again.inspect({kind:"table",range:s.name+"!A1:G4",include:"values,formulas",tableMaxRows:4,tableMaxCols:7});
 console.log(check.ndjson.slice(0,230));
 const preview=await again.render({sheetName:s.name,range:s===main?"A1:H8":s===local?"A1:G8":"A17:G24",scale:1,format:"png"});
 await fs.writeFile(new URL(s===main?"fields.png":s===local?"index.png":"checks.png",import.meta.url),new Uint8Array(await preview.arrayBuffer()));
}
const errors=await again.inspect({kind:"match",searchTerm:"#REF!|#DIV/0!|#VALUE!|#NAME\\?|#N/A|#NUM!|#NULL!|#SPILL!|#CALC!",options:{useRegex:true,maxResults:15}});
console.log(errors.ndjson.slice(0,240));
const control=again.worksheets.getItemAt(1);
again.recalculate();
for(const [ix,rs,keys,addr,png] of [
 [5,ftm.windows,{D:"fy_change",E:"ftm_change",F:"time",G:"other",H:"pe1_change",I:"pe_change",J:"local_pe_change"},"A1:J15","ftm"],
 [6,ftm.points,{K:"error",L:"pe",M:"pe_alt",N:"local_pe",O:"local_gap"},"A1:L18","ftm_points"],
 [7,revision.windows,{D:"raw",E:"time",F:"ex_time",G:"common_rate",I:"local_rate"},"A1:I18","revisions"],
 [8,controls,{C:"raw",D:"ex_time",E:"fixed_names",F:"rate",O:"breadth",Z:"check"},"A1:J12","rev_series"]]){
 const sh=again.worksheets.getItemAt(ix);
 const img=await again.render({sheetName:sh.name,range:addr,scale:1,format:"png"});
 await fs.writeFile(new URL(png+".png",import.meta.url),new Uint8Array(await img.arrayBuffer()));
 for(const [i,item] of rs.entries())for(const [col,k] of Object.entries(keys)){
  const v=sh.getRange(col+(i+2)).values[0][0];
  if(item[k]==null)assert.equal(v,null);
  else assert.ok(typeof v==="number"&&Math.abs(v-item[k])<(k==="error"?0.005:1e-9),JSON.stringify([ix,i,k,v,item[k]]));
 }
}
for(const [i,w] of win.entries()){
 for(const [col,key] of [["E","direct"],["F","linked"],["G","pe_direct"],["H","pe_linked"],["Q","actual1"],["R","actual2"]]){
  const x=yearCheck.getRange(col+(i+2)).values[0][0];
  if(w[key]==null)assert.equal(x,null);
  else assert.ok(Math.abs(x-w[key])<1e-10,JSON.stringify([i,key,x,w[key]]));
 }
}
for(const [i,p] of pts.entries()){
 for(const [col,key,scale] of [["F","np1",1e8],["G","np2",1e8],["H","pe1",1],["I","pe2",1]]){
  const x=yearCheck.getRange(col+(i+10)).values[0][0];
  if(p[key]==null)assert.equal(x,null);
  else assert.ok(Math.abs(x-p[key]/scale)<1e-8,JSON.stringify([i,key,x,p[key]]));
 }
}
for(const [i,w] of events.entries()){
 const cells=auditHistory.getRange("E"+(i+2)+":H"+(i+2)).values[0];
 for (const [j,key] of ["np_change","pe_change","prior_fy2","price_change"].entries()){
  if(w[key]===null)assert.equal(cells[j],null);
  else assert.ok(Math.abs(cells[j]-w[key])<1e-10,JSON.stringify([i,key,cells[j],w[key]]));
 }
}
for(const [i,row] of derived.entries()){
 const [ratio,base,end]=local.getRange("D"+(i+2)+":F"+(i+2)).values[0];
 assert.equal(base,row.base.value);
 assert.equal(end,row.end.value);
 assert.ok(Math.abs(ratio-row.ratio)<1e-10);
}
for(const [i,r] of checks.entries())assert.equal(control.getCell(i+1,5).values[0][0], r.passed?"一致":"有差异");
control.getRange("C2").values=[[200]];again.recalculate();
assert.equal(control.getRange("F2").values[0][0],"有差异");
console.log("Sheet identity, all field IDs, check formulas and one change verified.");
