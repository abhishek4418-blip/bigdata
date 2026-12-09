// Reusable Artifact Session callback. The presentation is supplied by the session.
export async function addSlides({presentation,input}) {
  const ink='#142238', muted='#62718a', accent='#c69b26';
  function text(s,value,x,y,w,h,size=28,color=ink,bold=false,font='Arial') {
    const sh=s.shapes.add({geometry:'textbox',position:{left:x,top:y,width:w,height:h},fill:'none',line:{fill:'none',width:0}});
    sh.text=value; sh.text.style={fontFamily:font,fontSize:size,color,bold}; return sh;
  }
  for (const page of input.pages) {
    const s=presentation.slides.add({width:1280,height:720});
    s.background.fill=page.dark?'#101b2d':'#ffffff';
    const fg=page.dark?'#ffffff':ink, secondary=page.dark?'#bccbdd':muted;
    text(s,page.title,64,48,1152,104,46,fg,true);
    if(page.kind==='chart') {
      if(page.subtitle)text(s,page.subtitle,68,144,1144,52,25,secondary);
      s.charts.add(page.type||'bar',{
        position:{left:70,top:212,width:1136,height:390},
        categories:page.categories,
        series:[{name:page.seriesName||'Chuyến hợp lệ',values:page.values,fill:'#e0b640',line:{fill:'#c69b26',width:2}}],
        hasLegend:false,
        barOptions:{direction:page.horizontal?'bar':'column',gapWidth:55},
        xAxis:{textStyle:{fontSize:page.horizontal?18:16,typeface:'Arial'},numberFormatCode:page.horizontal?'#,##0':'0'},
        yAxis:{textStyle:{fontSize:18,typeface:'Arial'},numberFormatCode:'#,##0'},
        chartFill:'#ffffff',plotAreaFill:'#ffffff',
        dataLabels:{showValue:!!page.labels,position:'outEnd',textStyle:{fontSize:17,typeface:'Arial'},numberFormatCode:'#,##0'}
      });
      if(page.footnote)text(s,page.footnote,70,632,1136,60,20,secondary);
    } else if(page.kind==='metrics') {
      for(let i=0;i<page.metrics.length;i++) {
        const m=page.metrics[i],x=i%2?664:72,y=i<2?204:404;
        text(s,m.value,x,y,540,92,58,page.dark?'#f5cb57':accent,true);
        text(s,m.label,x,y+102,530,70,26,secondary);
      }
      if(page.footnote)text(s,page.footnote,72,632,1136,48,20,secondary);
    } else if(page.kind==='image') {
      const fs=await import('node:fs/promises');
      s.images.add({blob:new Uint8Array(await fs.readFile(page.path)),contentType:'image/jpeg',alt:'Dashboard taxi trên dữ liệu NYC TLC thực',position:{left:64,top:162,width:1152,height:497},fit:'contain'});
    } else if(page.kind==='code') {
      text(s,page.body,70,190,1136,360,25,fg,false,'Consolas');
      text(s,page.footnote,70,590,1136,82,24,secondary);
    } else if(page.kind==='columns') {
      for(let i=0;i<page.columns.length;i++) {
        const col=page.columns[i],x=i===0?70:674;
        text(s,col.heading,x,178,535,70,30,page.dark?'#f5cb57':accent,true);
        text(s,col.body,x,267,535,355,27,fg);
      }
      if(page.footnote)text(s,page.footnote,70,640,1136,48,20,secondary);
    } else {
      let y=185;
      for(const row of page.rows) {
        if(typeof row==='string'){text(s,row,72,y,1136,100,29,fg);y+=105;}
        else {text(s,row.label,72,y,330,70,28,page.dark?'#f5cb57':accent,true);text(s,row.body,420,y,786,85,27,fg);y+=row.step||98;}
      }
      if(page.footnote)text(s,page.footnote,72,637,1136,55,20,secondary);
    }
    s.speakerNotes.text=page.notes||'';
  }
  return {added:input.pages.length};
}
