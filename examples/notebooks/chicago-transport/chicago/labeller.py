"""The labelling tool: one HTML page per kind of label, a CSV the page writes, and the ingest into a table.

The user is the only labeller. A notebook cell shows the page with `displayHTML`; the user labels, presses Download, and
uploads the CSV to the labels folder of the Volume (`LABELS_DIR`) with the Catalog Explorer upload. A later cell calls
`ingest`, which reads every file of one kind in the folder and writes the table.

The columns are fixed here, and the later notebooks read them:

    pairs   CSV  `labels_pair_<round_id>.csv`   pair_key, label, round_id, labelled_at
            table `audit_labels`                pair_key STRING, label STRING, round_id STRING,
                                                labelled_at TIMESTAMP, source_file STRING
    points  CSV  `labels_point_<round_id>.csv`  chip_id, round_id, x, y, class, labelled_at
            table `chip_labels`                 chip_id STRING, round_id STRING, x DOUBLE, y DOUBLE, class STRING,
                                                labelled_at TIMESTAMP, source_file STRING

* `label` is one of `LABELS` (`match`, `non_match`, `unsure`).
* `x` and `y` are pixel columns and rows of the chip image, origin top left, in the chip's own pixels.
* `class` is one of the classes the page was given (`car`, `truck`, `empty_stall` by default), or `none`: a chip the
  user marked as having nothing to label gets one row with that class and an empty `x` and `y`, so it counts as
  labelled and is not read as skipped.
* `round_id` names the sitting (`r1`, then `r2` for the items shown again to measure self-agreement).
* `labelled_at` is the browser's UTC time in ISO 8601.
* `source_file` is the file name a row came from.

One row per (`pair_key`, `round_id`) in `audit_labels`: when files of the same round overlap, the latest `labelled_at`
wins. Points are kept whole: a chip's rows of the latest file that holds the chip and round replace the others.
"""

# flake8: noqa: E501 - the page scripts are long lines of JavaScript in strings
import csv
import html
import json
import os
from datetime import datetime, timezone

LABELS = ("match", "non_match", "unsure")
PAIR_COLUMNS = ("pair_key", "label", "round_id", "labelled_at")
POINT_COLUMNS = ("chip_id", "round_id", "x", "y", "class", "labelled_at")
DEFAULT_CLASSES = ("car", "truck", "empty_stall")
NONE_CLASS = "none"

KINDS = {"pair": PAIR_COLUMNS, "point": POINT_COLUMNS}

PAIR_TABLE_SCHEMA = "pair_key string, label string, round_id string, labelled_at timestamp, source_file string"
POINT_TABLE_SCHEMA = (
    "chip_id string, round_id string, x double, y double, class string, labelled_at timestamp, source_file string"
)

# What `pair_html` shows of each row; every key but `pair_key` is optional.
PAIR_FIELDS = ("family", "d_m")
PAIR_SIDE_FIELDS = ("name", "provider", "brand", "address", "city", "state")


def file_name(kind, round_id):
    """The file name the page offers for download: `labels_pair_r1.csv`."""
    if kind not in KINDS:
        raise ValueError(f"unknown kind {kind!r}. Fix: use 'pair' or 'point'.")
    return f"labels_{kind}_{round_id}.csv"


def _json(value):
    """JSON for a script block: the text cannot end the block or open a comment."""
    return json.dumps(value).replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")


_STYLE = """
body{font:14px/1.4 -apple-system,Segoe UI,Helvetica,Arial,sans-serif;margin:0;padding:8px;color:#1b3139}
.bar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:8px}
button{font:inherit;padding:6px 12px;border:1px solid #8aa;background:#fff;border-radius:4px;cursor:pointer}
button.on{background:#1b3139;color:#fff}
button.go{background:#ff3621;color:#fff;border-color:#ff3621}
.card{border:1px solid #cbd5d9;border-radius:6px;padding:10px;margin-bottom:10px}
.two{display:grid;grid-template-columns:1fr 1fr;gap:12px}
.side{background:#f5f7f8;border-radius:4px;padding:8px}
.side b{display:block;font-size:15px}
.muted{color:#5a6f77}
.done{background:#e6f4ea}
textarea{width:100%;height:120px;font:12px monospace}
canvas{border:1px solid #8aa;cursor:crosshair;max-width:100%}
"""

# The helpers both pages share: the clock, the CSV text, the download, and the fallback that shows the text.
_COMMON_JS = """
function nowIso(){return new Date().toISOString();}
function escHtml(s){return String(s===null||s===undefined?'':s).replace(/[&<>"']/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c];});}
function csvText(header, rows){
  var out=[header.join(',')];
  rows.forEach(function(r){out.push(r.map(function(v){
    v=(v===null||v===undefined)?'':String(v);
    return /[",\\n]/.test(v)?'"'+v.replace(/"/g,'""')+'"':v;}).join(','));});
  return out.join('\\n')+'\\n';
}
function download(name, text){
  var blob=new Blob([text],{type:'text/csv'});
  var a=document.createElement('a');
  a.href=URL.createObjectURL(blob); a.download=name;
  document.body.appendChild(a); a.click();
  setTimeout(function(){URL.revokeObjectURL(a.href); a.remove();},500);
}
function showText(text){
  var t=document.getElementById('csvbox'); t.style.display='block'; t.value=text; t.select();
}
function parseCsv(text){
  var rows=[],row=[],cur='',q=false;
  for(var i=0;i<text.length;i++){
    var c=text[i];
    if(q){ if(c=='"'){ if(text[i+1]=='"'){cur+='"';i++;} else q=false; } else cur+=c; }
    else if(c=='"') q=true;
    else if(c==','){row.push(cur);cur='';}
    else if(c=='\\n'){row.push(cur);rows.push(row);row=[];cur='';}
    else if(c!='\\r') cur+=c;
  }
  if(cur.length||row.length){row.push(cur);rows.push(row);}
  return rows;
}
"""


def _page(title, body, script):
    return (
        f"<!doctype html><html><head><meta charset='utf-8'><title>{html.escape(title)}</title>"
        f"<style>{_STYLE}</style></head><body>{body}<script>{script}</script></body></html>"
    )


def pair_html(rows, round_id):
    """The page that labels record pairs: match, not a match, or unsure.

    `rows` is a list of dicts. `pair_key` is required; `family`, `d_m` and, for each side `a` and `b`,
    `<side>_name`, `<side>_provider`, `<side>_brand`, `<side>_address`, `<side>_city` and `<side>_state` are shown when
    present. Keys: `1` or `m` match, `2` or `n` not a match, `3` or `u` unsure, the arrows move. A pair is shown with
    no earlier label, so a repeat is an honest second opinion. Download writes `labels_pair_<round_id>.csv`.
    """
    rows = list(rows)
    missing = [i for i, r in enumerate(rows) if not r.get("pair_key")]
    if missing:
        raise ValueError(
            f"row(s) {missing[:5]} have no pair_key. Fix: every pair needs the key the labels are saved under."
        )
    data = [
        {
            k: (None if r.get(k) is None else str(r.get(k)))
            for k in ("pair_key", *PAIR_FIELDS, *[f"{s}_{f}" for s in "ab" for f in PAIR_SIDE_FIELDS])
        }
        for r in rows
    ]
    body = (
        "<div class='bar'><b>Pairs</b> <span id='prog' class='muted'></span> "
        "<button id='prev'>Back</button><button id='next'>Next</button> "
        "<button id='load' title='Load a file saved earlier to carry on'>Load a saved file</button>"
        "<input type='file' id='file' accept='.csv' style='display:none'> "
        "<button class='go' id='dl'>Download CSV</button><button id='show'>Show CSV text</button></div>"
        "<div id='card' class='card'></div>"
        "<div class='muted'>Keys: 1 or m = match, 2 or n = not a match, 3 or u = unsure, left and right arrows move. "
        "Are these two records the same place? Press Download when you stop, and again when you finish.</div>"
        "<textarea id='csvbox' style='display:none' readonly></textarea>"
    )
    script = (
        f"var ROWS={_json(data)};var ROUND={_json(str(round_id))};var HEADER={_json(list(PAIR_COLUMNS))};"
        f"var FILE={_json(file_name('pair', round_id))};var LABELS={_json(list(LABELS))};" + _COMMON_JS + """
var answers={}; var at=0;
var SIDE=['name','provider','brand','address','city','state'];
function esc(s){return String(s===null||s===undefined?'':s).replace(/[&<>"]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c];});}
function side(r,p){
  var parts=SIDE.map(function(f){return r[p+'_'+f];}).filter(function(v){return v;});
  return "<div class='side'><b>"+esc(r[p+'_name']||'(no name)')+"</b>"+
    "<div>"+esc(['provider','brand','address','city','state'].map(function(f){return r[p+'_'+f];}).filter(function(v){return v;}).join(' | '))+"</div></div>";
}
function render(){
  var r=ROWS[at]; var ans=answers[r.pair_key];
  var n=Object.keys(answers).length;
  document.getElementById('prog').textContent='pair '+(at+1)+' of '+ROWS.length+'; labelled '+n;
  var meta=[]; if(r.family) meta.push('family: '+r.family.replace(/_/g,' '));
  if(r.d_m!==null&&r.d_m!==undefined) meta.push('distance: '+Math.round(Number(r.d_m))+' m');
  var h="<div class='two'>"+side(r,'a')+side(r,'b')+"</div><p class='muted'>"+esc(meta.join('   '))+"</p><div class='bar'>";
  LABELS.forEach(function(l,i){
    h+="<button data-l='"+l+"' class='"+(ans&&ans.label==l?'on':'')+"'>"+['Match','Not a match','Unsure'][i]+"</button>";});
  h+="</div>";
  var c=document.getElementById('card'); c.innerHTML=h; c.className='card'+(ans?' done':'');
  Array.prototype.forEach.call(c.querySelectorAll('button'),function(b){b.onclick=function(){choose(b.getAttribute('data-l'));};});
}
function choose(l){
  var r=ROWS[at]; answers[r.pair_key]={label:l,at:nowIso()};
  if(at<ROWS.length-1) at++;
  render();
}
function move(d){at=Math.max(0,Math.min(ROWS.length-1,at+d));render();}
function rowsOut(){
  var out=[];
  ROWS.forEach(function(r){var a=answers[r.pair_key]; if(a) out.push([r.pair_key,a.label,ROUND,a.at]);});
  return out;
}
document.getElementById('prev').onclick=function(){move(-1);};
document.getElementById('next').onclick=function(){move(1);};
document.getElementById('dl').onclick=function(){download(FILE,csvText(HEADER,rowsOut()));};
document.getElementById('show').onclick=function(){showText(csvText(HEADER,rowsOut()));};
document.getElementById('load').onclick=function(){document.getElementById('file').click();};
document.getElementById('file').onchange=function(e){
  var f=e.target.files[0]; if(!f) return;
  var rd=new FileReader();
  rd.onload=function(){
    var rows=parseCsv(rd.result); var head=rows.shift();
    if(head.join(',')!=HEADER.join(',')){alert('This file does not have the columns '+HEADER.join(', '));return;}
    var keys={}; ROWS.forEach(function(r){keys[r.pair_key]=1;});
    rows.forEach(function(r){ if(r[2]==ROUND && keys[r[0]] && LABELS.indexOf(r[1])>=0) answers[r[0]]={label:r[1],at:r[3]}; });
    render();
  };
  rd.readAsText(f);
};
document.addEventListener('keydown',function(e){
  var k=e.key.toLowerCase();
  if(k=='1'||k=='m') choose('match'); else if(k=='2'||k=='n') choose('non_match'); else if(k=='3'||k=='u') choose('unsure');
  else if(k=='arrowleft') move(-1); else if(k=='arrowright') move(1);
});
if(ROWS.length) render(); else document.getElementById('card').textContent='No pairs to label.';
"""
    )
    return _page("Pair labeller", body, script)


def points_html(chips, round_id, classes=DEFAULT_CLASSES):
    """The page that labels points on image chips: click to add a point of the current class.

    `chips` is a list of dicts: `chip_id`, `image` (a PNG or JPEG data URI) and `width`, `height` (the chip's pixels).
    Keys `1`, `2`, `3`... choose the class in the order of `classes`; a click on an existing point removes it; "Nothing
    here" marks a chip with no points as labelled. Download writes `labels_point_<round_id>.csv`.
    """
    chips = list(chips)
    classes = list(classes)
    if not classes or NONE_CLASS in classes:
        raise ValueError(
            f"classes must be a non-empty list that does not use {NONE_CLASS!r}. Fix: pass e.g. {DEFAULT_CLASSES}."
        )
    for i, c in enumerate(chips):
        if not (c.get("chip_id") and c.get("image") and c.get("width") and c.get("height")):
            raise ValueError(
                f"chip {i} needs chip_id, image (a data URI), width and height. Fix: build the chips with those keys."
            )
    data = [
        {"chip_id": str(c["chip_id"]), "image": c["image"], "width": int(c["width"]), "height": int(c["height"])}
        for c in chips
    ]
    body = (
        "<div class='bar'><b>Points</b> <span id='prog' class='muted'></span> "
        "<span id='classes'></span> <button id='load'>Load a saved file</button>"
        "<input type='file' id='file' accept='.csv' style='display:none'> "
        "<button class='go' id='dl'>Download CSV</button><button id='show'>Show CSV text</button></div>"
        "<div id='chips'></div>"
        "<div class='muted'>Keys 1, 2, 3 choose the class. Click the image to add a point; click a point to remove it. "
        "Press Download when you stop, and again when you finish.</div>"
        "<textarea id='csvbox' style='display:none' readonly></textarea>"
    )
    script = (
        f"var CHIPS={_json(data)};var ROUND={_json(str(round_id))};var HEADER={_json(list(POINT_COLUMNS))};"
        f"var FILE={_json(file_name('point', round_id))};var CLASSES={_json(classes)};var NONE={_json(NONE_CLASS)};"
        + _COMMON_JS
        + """
var COLORS=['#ff3621','#1b6ef3','#2ca02c','#9467bd','#e377c2','#ff7f0e'];
var points={}; var empty={}; var current=0; var views=[]; var stamp={};
function updateClasses(){
  var h=''; CLASSES.forEach(function(c,i){
    h+="<button class='"+(i==current?'on':'')+"' data-i='"+i+"' style='border-color:"+COLORS[i%COLORS.length]+"'>"+(i+1)+' '+escHtml(c.replace(/_/g,' '))+"</button> ";});
  var el=document.getElementById('classes'); el.innerHTML=h;
  Array.prototype.forEach.call(el.querySelectorAll('button'),function(b){b.onclick=function(){current=Number(b.getAttribute('data-i'));updateClasses();};});
}
function draw(i){
  var v=views[i], ctx=v.canvas.getContext('2d');
  ctx.drawImage(v.img,0,0,v.canvas.width,v.canvas.height);
  (points[CHIPS[i].chip_id]||[]).forEach(function(p){
    ctx.beginPath(); ctx.arc(p.x*v.scale,p.y*v.scale,6,0,6.2832);
    ctx.lineWidth=2; ctx.strokeStyle=COLORS[CLASSES.indexOf(p.cls)%COLORS.length]; ctx.stroke();
    ctx.fillStyle=ctx.strokeStyle; ctx.fillRect(p.x*v.scale-1,p.y*v.scale-1,3,3);
  });
  var n=(points[CHIPS[i].chip_id]||[]).length;
  v.count.textContent=n+' point'+(n==1?'':'s')+(empty[CHIPS[i].chip_id]?'; marked as nothing here':'');
  progress();
}
function progress(){
  var done=0; CHIPS.forEach(function(c){ if((points[c.chip_id]||[]).length||empty[c.chip_id]) done++; });
  document.getElementById('prog').textContent='chips labelled '+done+' of '+CHIPS.length;
}
function build(){
  var root=document.getElementById('chips');
  CHIPS.forEach(function(c,i){
    var div=document.createElement('div'); div.className='card';
    var t=document.createElement('div'); t.className='bar'; var nm=document.createElement('b'); nm.textContent=c.chip_id; t.appendChild(nm);
    var count=document.createElement('span'); count.className='muted'; t.appendChild(count);
    var nb=document.createElement('button'); nb.textContent='Nothing here'; t.appendChild(nb);
    var cv=document.createElement('canvas');
    var scale=Math.min(1,640/c.width); cv.width=Math.round(c.width*scale); cv.height=Math.round(c.height*scale);
    div.appendChild(t); div.appendChild(cv); root.appendChild(div);
    var img=new Image(); views[i]={canvas:cv,img:img,scale:scale,count:count};
    img.onload=function(){draw(i);}; img.src=c.image;
    cv.onclick=function(e){
      var r=cv.getBoundingClientRect(); var x=(e.clientX-r.left)*(cv.width/r.width)/scale, y=(e.clientY-r.top)*(cv.height/r.height)/scale;
      var list=points[c.chip_id]||(points[c.chip_id]=[]);
      for(var k=0;k<list.length;k++){
        if(Math.hypot(list[k].x-x,list[k].y-y)*scale<8){list.splice(k,1);draw(i);return;}
      }
      list.push({x:x,y:y,cls:CLASSES[current],at:nowIso()}); delete empty[c.chip_id]; draw(i);
    };
    nb.onclick=function(){ if(!(points[c.chip_id]||[]).length){empty[c.chip_id]=nowIso();draw(i);} };
  });
}
function rowsOut(){
  var out=[];
  CHIPS.forEach(function(c){
    var list=points[c.chip_id]||[];
    list.forEach(function(p){out.push([c.chip_id,ROUND,p.x.toFixed(1),p.y.toFixed(1),p.cls,p.at]);});
    if(!list.length&&empty[c.chip_id]) out.push([c.chip_id,ROUND,'','',NONE,empty[c.chip_id]]);
  });
  return out;
}
document.getElementById('dl').onclick=function(){download(FILE,csvText(HEADER,rowsOut()));};
document.getElementById('show').onclick=function(){showText(csvText(HEADER,rowsOut()));};
document.getElementById('load').onclick=function(){document.getElementById('file').click();};
document.getElementById('file').onchange=function(e){
  var f=e.target.files[0]; if(!f) return;
  var rd=new FileReader();
  rd.onload=function(){
    var rows=parseCsv(rd.result); var head=rows.shift();
    if(head.join(',')!=HEADER.join(',')){alert('This file does not have the columns '+HEADER.join(', '));return;}
    var idx={}; CHIPS.forEach(function(c,i){idx[c.chip_id]=i;});
    rows.forEach(function(r){
      if(r[1]!=ROUND||!(r[0] in idx)) return;
      if(r[4]==NONE){empty[r[0]]=r[5];return;}
      (points[r[0]]||(points[r[0]]=[])).push({x:Number(r[2]),y:Number(r[3]),cls:r[4],at:r[5]});
    });
    CHIPS.forEach(function(c,i){ if(views[i].img.complete) draw(i); });
  };
  rd.readAsText(f);
};
document.addEventListener('keydown',function(e){
  var n=Number(e.key); if(n>=1&&n<=CLASSES.length){current=n-1;updateClasses();}
});
updateClasses(); build(); progress();
"""
    )
    return _page("Point labeller", body, script)


def _text(row, key):
    v = row.get(key)
    return "" if v is None else str(v).strip()


def _read(path, kind):
    columns = KINDS[kind]
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or ()) != columns:
            raise ValueError(
                f"{os.path.basename(path)} has columns {list(reader.fieldnames or [])}, not {list(columns)}. "
                f"Fix: upload the file the {kind} labeller downloaded, unchanged."
            )
        return list(reader)


def read_pair_csv(path):
    """The rows of a pair CSV as dicts (`pair_key`, `label`, `round_id`, `labelled_at`), checked."""
    out = []
    for i, row in enumerate(_read(path, "pair"), start=2):
        rec = {c: _text(row, c) for c in PAIR_COLUMNS}
        if not rec["pair_key"] or rec["label"] not in LABELS or not rec["round_id"]:
            raise ValueError(
                f"{os.path.basename(path)} line {i}: pair_key, a label of {list(LABELS)} and a round_id are required "
                f"(got {rec}). Fix: re-download the file from the labeller."
            )
        out.append(rec)
    return out


def read_point_csv(path):
    """The rows of a point CSV as dicts: `x` and `y` are floats (None for a `none` row), the rest text."""
    out = []
    for i, row in enumerate(_read(path, "point"), start=2):
        rec = {c: _text(row, c) for c in POINT_COLUMNS}
        if not rec["chip_id"] or not rec["round_id"] or not rec["class"]:
            raise ValueError(
                f"{os.path.basename(path)} line {i}: chip_id, round_id and class are required (got {rec})."
            )
        if rec["class"] == NONE_CLASS:
            rec["x"] = rec["y"] = None
        else:
            try:
                rec["x"], rec["y"] = float(rec["x"]), float(rec["y"])
            except ValueError:
                raise ValueError(
                    f"{os.path.basename(path)} line {i}: x and y must be numbers (got {rec['x']!r}, {rec['y']!r})."
                ) from None
        out.append(rec)
    return out


def _when(text):
    """A UTC datetime from the browser's ISO time (`2026-12-29T22:40:11.123Z`); None when it does not parse."""
    try:
        t = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return t.astimezone(timezone.utc).replace(tzinfo=None) if t.tzinfo else t


def pair_rows(labels_dir):
    """Every pair label of the folder, one per (`pair_key`, `round_id`), the latest `labelled_at` winning."""
    best = {}
    for name in sorted(os.listdir(labels_dir)) if os.path.isdir(labels_dir) else []:
        if not (name.startswith("labels_pair_") and name.endswith(".csv")):
            continue
        for r in read_pair_csv(os.path.join(labels_dir, name)):
            stamp = _when(r["labelled_at"])
            key = (r["pair_key"], r["round_id"])
            if key not in best or (stamp or datetime.min) >= (best[key][0] or datetime.min):
                best[key] = (stamp, (r["pair_key"], r["label"], r["round_id"], stamp, name))
    return [v[1] for v in best.values()]


def point_rows(labels_dir):
    """Every point label of the folder; for a chip and round, the rows of the latest file that holds them."""
    latest = {}
    files = {}
    for name in sorted(os.listdir(labels_dir)) if os.path.isdir(labels_dir) else []:
        if not (name.startswith("labels_point_") and name.endswith(".csv")):
            continue
        rows = read_point_csv(os.path.join(labels_dir, name))
        files[name] = rows
        stamps = {}
        for r in rows:
            key = (r["chip_id"], r["round_id"])
            stamps[key] = max(stamps.get(key, datetime.min), _when(r["labelled_at"]) or datetime.min)
        for key, stamp in stamps.items():
            if key not in latest or stamp >= latest[key][0]:
                latest[key] = (stamp, name)
    out = []
    for name, rows in files.items():
        for r in rows:
            if latest[(r["chip_id"], r["round_id"])][1] == name:
                out.append((r["chip_id"], r["round_id"], r["x"], r["y"], r["class"], _when(r["labelled_at"]), name))
    return out


def ingest(spark, labels_dir, kind, table):
    """Read every `labels_<kind>_*.csv` in `labels_dir` and write the rows to `table` (replaced). Returns the row count.

    A folder with no file writes an empty table with the columns above, so a later cell can count it.
    """
    if kind == "pair":
        rows, schema = pair_rows(labels_dir), PAIR_TABLE_SCHEMA
    elif kind == "point":
        rows, schema = point_rows(labels_dir), POINT_TABLE_SCHEMA
    else:
        raise ValueError(f"unknown kind {kind!r}. Fix: use 'pair' or 'point'.")
    spark.createDataFrame(rows, schema).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    return len(rows)
