import { type DiagramProps, at, Legend } from "./util";

const TITLE = "One copy of the tables, three engines";
const DESC = "Lakehouse tables serve applications through three engines. Synced tables keep Lakebase, a managed Postgres database with PostGIS, current for low-latency serving. Databricks SQL queries the same tables in place, on either a Lakehouse SQL warehouse or Lakehouse//RT (Public Preview) for low-latency, high-concurrency reads, with the same SQL. All three serve applications.";

const LEGEND = [
        { cls: "sw-sync", text: "synced tables to Lakebase" },
        { cls: "sw-gold", text: "DBSQL on a Lakehouse warehouse" },
        { cls: "sw-coral", text: "the same SQL on Lakehouse//RT" },
];

export function ThreeEngines({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 520" role="img" aria-labelledby="dg-engines-t dg-engines-d">
        <title id="dg-engines-t">{TITLE}</title>
        <desc id="dg-engines-d">{DESC}</desc>

    <defs>
      <radialGradient id="g2a" cx="45%" cy="50%" r="55%"><stop offset="0" stopColor="#ff3621" stopOpacity=".14"/><stop offset="1" stopColor="#ff3621" stopOpacity="0"/></radialGradient>
      <linearGradient id="pipeG" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stopColor="#ff8a73"/><stop offset=".55" stopColor="#ff3621"/><stop offset="1" stopColor="#98c9b8"/></linearGradient>
      <linearGradient id="sqlG" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stopColor="#ff8a73"/><stop offset="1" stopColor="#e8c46a"/></linearGradient>
      <linearGradient id="cylG" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stopColor="#2e5f57"/><stop offset=".5" stopColor="#3f7d70"/><stop offset="1" stopColor="#244c46"/></linearGradient>
      <linearGradient id="dbsqlFill" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stopColor="#3b3320"/><stop offset="1" stopColor="#211f19"/></linearGradient>
      <linearGradient id="whFill" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stopColor="#2a2a2c"/><stop offset="1" stopColor="#1d2224"/></linearGradient>
      <linearGradient id="rtFill" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stopColor="#3a2420"/><stop offset="1" stopColor="#22201f"/></linearGradient>
      <linearGradient id="mapG" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stopColor="#173039"/><stop offset="1" stopColor="#12252c"/></linearGradient>
      <filter id="glow2" x="-400%" y="-400%" width="900%" height="900%"><feGaussianBlur stdDeviation="7" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>
      <filter id="shd2" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35"/></filter>
      <clipPath id="cSQL"><rect x="404" y="296" width="192" height="130" rx="16"/></clipPath>
      <clipPath id="cWH"><rect x="636" y="276" width="220" height="74" rx="14"/></clipPath>
      <clipPath id="cRT"><rect x="636" y="378" width="220" height="80" rx="14"/></clipPath>
      <pattern id="grat2" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55"/></pattern>
      <pattern id="mapgrid" width="22" height="22" patternUnits="userSpaceOnUse"><path d="M22 0H0V22" fill="none" stroke="#2b4650" strokeWidth=".7"/></pattern>
    </defs>
    <rect width="1240" height="520" fill="url(#grat2)" opacity=".45"/>
    <rect width="1240" height="520" fill="url(#g2a)"/>

    
    <g className="reveal r1">
      <rect x="30" y="96" width="330" height="300" rx="18" fill="rgba(255,138,115,.04)" stroke="#ff8a73" strokeOpacity=".6" strokeWidth="1.4" strokeDasharray="7 6"/>
      <path d="M52,132 L66,118 L80,132 M56,129v9h20v-9" fill="none" stroke="#ff8a73" strokeWidth="2" strokeLinejoin="round"/>
      <text data-keep="1" x="90" y="135" fontSize="17.5" fontWeight="700" fill="#f9f7f4">Lakehouse tables</text>
      <g fontSize="15.5" fontWeight="600">
        <g className="node" transform="translate(54,158)"><rect className="box" width="140" height="80" rx="12" fill="#1f3841" stroke="#c98a5a" strokeWidth="1.5" filter="url(#shd2)"/>
          <g stroke="#c98a5a" strokeWidth="1" opacity=".8"><path d="M16,18h108M16,32h108M16,46h108M52,12v42M88,12v42"/></g><text data-keep="1" x="70" y="70" fill="#e3b48f" textAnchor="middle">Bronze</text></g>
        <g className="node" transform="translate(202,158)"><rect className="box" width="140" height="80" rx="12" fill="#1f3841" stroke="#b8c4c9" strokeWidth="1.5" filter="url(#shd2)"/>
          <g stroke="#b8c4c9" strokeWidth="1" opacity=".8"><path d="M16,18h108M16,32h108M16,46h108M52,12v42M88,12v42"/></g><text data-keep="1" x="70" y="70" fill="#dbe3e6" textAnchor="middle">Silver</text></g>
        <g className="node" transform="translate(54,248)"><rect className="box" width="140" height="80" rx="12" fill="#1f3841" stroke="#e8c46a" strokeWidth="1.5" filter="url(#shd2)"/>
          <g stroke="#e8c46a" strokeWidth="1" opacity=".8"><path d="M16,18h108M16,32h108M16,46h108M52,12v42M88,12v42"/></g><text data-keep="1" x="70" y="70" fill="#f3d98f" textAnchor="middle">Gold</text></g>
        <g className="node" transform="translate(202,248)"><rect className="box" width="140" height="80" rx="12" fill="#1f3841" stroke="#c8b6e2" strokeWidth="1.5" filter="url(#shd2)"/>
          <g stroke="#c8b6e2" strokeWidth="1" opacity=".8"><path d="M16,18h108M16,32h108M16,46h108M52,12v42M88,12v42"/></g><text data-keep="1" x="70" y="70" fill="#e3d8f3" textAnchor="middle">Feature</text></g>
      </g>
      <text data-keep="1" x="195" y="372" fontSize="14" fill="#a7b6ba" textAnchor="middle">Delta tables · Iceberg tables</text>
    </g>

    
    <g fill="none" strokeLinecap="round">
      <path className={at(reveal, 2)} d="M361,128 C 470,114 560,142 648,128" stroke="#ff3621" strokeOpacity=".22" strokeWidth="20" filter="url(#glow2)"/>
      <path className={at(reveal, 2, "draw")} id="lnC" pathLength="1" d="M361,128 C 470,114 560,142 648,128" stroke="url(#pipeG)" strokeWidth="6.5"/>
      <path className={at(reveal, 2)} id="lnT" d="M361,166 C 470,154 560,178 648,166" stroke="url(#pipeG)" strokeWidth="3.5" strokeDasharray="2 9" opacity=".8"/>
    </g>
    <g className={at(reveal, 2, "reveal r2")}>
      <text data-keep="1" x="510" y="84" fontSize="16.5" fontWeight="700" fill="#ff8a73" textAnchor="middle">Synced tables</text>
      <text data-keep="1" x="510" y="102" fontSize="13.5" fill="#a7b6ba" textAnchor="middle">governed copy kept current</text>
      <text data-keep="1" x="510" y="152" fontSize="13.5" fill="#f9f7f4" textAnchor="middle">continuous</text>
      <text data-keep="1" x="510" y="190" fontSize="13.5" fill="#a7b6ba" textAnchor="middle">triggered</text>
    </g>
    <g className={at(reveal, 2, "reveal r3 node")}>
      <ellipse cx="730" cy="212" rx="92" ry="11" fill="#000" opacity=".3"/>
      <path className="box" d="M646,68 v128 a84,20 0 0,0 168,0 v-128" fill="url(#cylG)" stroke="#98c9b8" strokeWidth="1.6"/>
      <ellipse cx="730" cy="68" rx="84" ry="20" fill="#4f9484" stroke="#98c9b8" strokeWidth="1.6"/>
      <path d="M646,112 a84,20 0 0,0 168,0 M646,156 a84,20 0 0,0 168,0" fill="none" stroke="#98c9b8" strokeOpacity=".5" strokeWidth="1.2"/>
      <text data-keep="1" x="730" y="126" fontSize="18.5" fontWeight="700" fill="#f9f7f4" textAnchor="middle">Lakebase</text>
      <text data-keep="1" x="730" y="145" fontSize="14" fill="#d7ece4" textAnchor="middle">Operational Postgres</text>
      <rect x="684" y="164" width="92" height="20" rx="10" fill="#0f1e24" stroke="#98c9b8" strokeOpacity=".7"/>
      <text data-keep="1" x="730" y="178" fontSize="13.5" fill="#98c9b8" textAnchor="middle">+ PostGIS</text>
    </g>

    
    <g fill="none" strokeLinecap="round">
      <path className={at(reveal, 1, "draw")} id="lnSQL" pathLength="1" d="M361,362 C 378,357 388,367 402,362" stroke="url(#sqlG)" strokeWidth="4"/>
    </g>
    <text data-keep="1" className={at(reveal, 1)} x="500" y="282" fontSize="17.5" fontWeight="700" fill="#e8c46a" textAnchor="middle">Query in place <tspan fontSize="13" fontWeight="400" fill="#a7b6ba">· no copy</tspan></text>
    

    
    <g className={at(reveal, 1, "reveal r2 node")}>
      <rect className="box" x="404" y="296" width="192" height="130" rx="16" fill="url(#dbsqlFill)" stroke="#e8c46a" strokeWidth="1.7" filter="url(#shd2)"/>
      <rect x="404" y="296" width="192" height="5" fill="#e8c46a" clipPath="url(#cSQL)"/>
      <text data-keep="1" x="500" y="330" fontSize="21" fontWeight="800" fill="#f9f7f4" textAnchor="middle" letterSpacing=".5">DBSQL</text>
      <text x="500" y="350" fontSize="14" fill="#e8c46a" textAnchor="middle">same SQL syntax</text>
      <rect x="414" y="362" width="172" height="56" rx="8" fill="#0f1e24" stroke="#2b4650"/>
      <text data-keep="1" x="422" y="381" fontFamily="ui-monospace,Menlo,monospace" fontSize="13.5" fill="#f3d98f">SELECT … WHERE</text>
      <text data-keep="1" x="422" y="404" fontFamily="ui-monospace,Menlo,monospace" fontSize="13.5" fill="#f3d98f">ST_Within(pt, zone)</text>
    </g>

    
    <g fill="none" strokeLinecap="round">
      <path className={at(reveal, 1)} id="lnWH" d="M596,340 C 614,340 618,313 634,313" stroke="#e8c46a" strokeWidth="2.6" strokeOpacity=".75"/>
      <path className={at(reveal, 1)} id="lnRT" d="M596,382 C 614,382 618,418 634,418" stroke="#ff8a73" strokeWidth="3.2" strokeOpacity=".9"/>
    </g>

    
    <g className={at(reveal, 1, "reveal r3 node")}>
      <rect className="box" x="636" y="276" width="220" height="74" rx="14" fill="url(#whFill)" stroke="#e8c46a" strokeOpacity=".8" strokeWidth="1.5" filter="url(#shd2)"/>
      <rect x="636" y="276" width="220" height="4" fill="#e8c46a" clipPath="url(#cWH)"/>
      <path d="M654,312 L668,298 L682,312 M658,309v9h20v-9" fill="none" stroke="#e8c46a" strokeWidth="2" strokeLinejoin="round"/>
      <text data-keep="1" x="694" y="304" fontSize="16.5" fontWeight="700" fill="#f9f7f4">Lakehouse</text>
      <text data-keep="1" x="694" y="326" fontSize="14" fill="#e8c46a">SQL warehouse</text>
      <text x="654" y="346" fontSize="14" fill="#a7b6ba">analytics at scale</text>
    </g>

    
    <g className={at(reveal, 1, "reveal r3")}>
      <rect x="685" y="353" width="122" height="22" rx="11" fill="#0f1e24" stroke="#f9f7f4" strokeOpacity=".35"/>
      <path d="M697,360 h14 l-4,-4 M711,368 h-14 l4,4" fill="none" stroke="#f9f7f4" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round"/>
      <text data-keep="1" x="755" y="368" fontSize="13" fill="#f9f7f4" textAnchor="middle">engine swap</text>
    </g>

    
    <g className={at(reveal, 1, "reveal r3 node")}>
      <rect className="box" x="636" y="378" width="220" height="80" rx="14" fill="url(#rtFill)" stroke="#ff8a73" strokeWidth="1.7" filter="url(#shd2)"/>
      <rect x="636" y="378" width="220" height="4" fill="#ff8a73" clipPath="url(#cRT)"/>
      <path d="M654,414 L668,400 L682,414 M658,411v9h20v-9" fill="none" stroke="#ff8a73" strokeWidth="2" strokeLinejoin="round"/>
      <path d="M697,400 l-7,12 h7 l-5,10 l12,-15 h-7 l5,-7 z" fill="#ff3621"/>
      <text data-keep="1" x="712" y="410" fontSize="16.5" fontWeight="700" fill="#f9f7f4">Lakehouse//RT</text>
      <rect x="712" y="415" width="118" height="19" rx="9.5" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".7"/>
      <text data-keep="1" x="771" y="428.5" fontSize="13" fill="#ff8a73" textAnchor="middle">Public Preview</text>
      <text data-keep="1" x="654" y="449" fontSize="13" fill="#d9c7c2">Real-time · high concurrency</text>
    </g>

    
    <g fill="none">
      <path className={at(reveal, 2)} id="lnApp1" d="M818,130 C 870,130 870,176 918,176" stroke="#98c9b8" strokeWidth="3" strokeOpacity=".75" strokeDasharray="5 6"/>
      <path className={at(reveal, 2)} id="lnApp2" d="M858,313 C 890,313 890,268 918,268" stroke="#e8c46a" strokeWidth="2.4" strokeOpacity=".6" strokeDasharray="5 7"/>
      <path className={at(reveal, 2)} id="lnApp3" d="M858,418 C 896,418 890,346 918,346" stroke="#ff8a73" strokeWidth="3" strokeOpacity=".8" strokeDasharray="5 6"/>
    </g>
    <text data-keep="1" className={at(reveal, 2)} x="730" y="232" fontSize="13.5" fill="#98c9b8" textAnchor="middle">high-concurrency · low-latency</text>
    <text data-keep="1" className={at(reveal, 2)} x="730" y="256" fontSize="13.5" fill="#98c9b8" textAnchor="middle">transactions + PostGIS</text>

    
    <g className={at(reveal, 2, "reveal r4 node")}>
      <rect className="box" x="922" y="70" width="290" height="330" rx="16" fill="#16282f" stroke="#c8b6e2" strokeOpacity=".75" strokeWidth="1.5" filter="url(#shd2)"/>
      <circle cx="942" cy="88" r="4" fill="#ff3621"/><circle cx="956" cy="88" r="4" fill="#e8c46a"/><circle cx="970" cy="88" r="4" fill="#98c9b8"/>
      <text data-keep="1" x="1196" y="92" fontSize="14" fill="#a7b6ba" textAnchor="end">Application layer</text>
      <rect x="936" y="104" width="176" height="230" rx="10" fill="url(#mapG)"/><rect x="936" y="104" width="176" height="230" rx="10" fill="url(#mapgrid)" opacity=".8"/>
      <path d="M940,270 C 970,240 1000,276 1030,246 S 1085,220 1108,236" fill="none" stroke="#9fc3d6" strokeOpacity=".5" strokeWidth="1.5"/>
      <path d="M966,136 L1006,168 L1050,156 L1090,190 L1072,244 L1012,266 L970,234 Z" fill="rgba(200,182,226,.10)" stroke="#c8b6e2" strokeOpacity=".6"/>
      <g><circle className="pulse" cx="1008" cy="190" r="11" fill="#ff3621" opacity=".35"/><circle cx="1008" cy="190" r="4.5" fill="#ff3621"/></g>
      <g><circle className="pulse p2" cx="1054" cy="222" r="11" fill="#ff3621" opacity=".35"/><circle cx="1054" cy="222" r="4.5" fill="#ff3621"/></g>
      <g><circle className="pulse p3" cx="984" cy="218" r="11" fill="#ff3621" opacity=".35"/><circle cx="984" cy="218" r="4.5" fill="#ff3621"/></g>
      <g><rect x="1120" y="104" width="78" height="22" rx="6" fill="#1f3841"/><rect x="1120" y="132" width="78" height="22" rx="6" fill="#1f3841"/><rect x="1120" y="160" width="78" height="22" rx="6" fill="#1f3841"/>
        <rect x="1128" y="112" width="44" height="6" rx="3" fill="#86999f"/><rect x="1128" y="140" width="56" height="6" rx="3" fill="#86999f"/><rect x="1128" y="168" width="36" height="6" rx="3" fill="#86999f"/></g>
      <text data-keep="1" x="1067" y="362" fontSize="16" fontWeight="600" fill="#f9f7f4" textAnchor="middle">Applications</text>
      <text data-keep="1" x="1067" y="380" fontSize="13.5" fill="#a7b6ba" textAnchor="middle">backed by any of the three engines</text>
    </g>

    
    <g className="particles">
      <circle className={at(reveal, 2)} r="5.5" fill="#fff" filter="url(#glow2)"><animateMotion dur="1.2s" repeatCount="indefinite"><mpath href="#lnC"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="4.4" fill="#ffd2c9"><animateMotion dur="1.2s" begin=".4s" repeatCount="indefinite"><mpath href="#lnC"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="4.4" fill="#ffd2c9"><animateMotion dur="1.2s" begin=".8s" repeatCount="indefinite"><mpath href="#lnC"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="4.2" fill="#ffb3a3"><animateMotion dur="4s" repeatCount="indefinite" keyPoints="0;1;1" keyTimes="0;.25;1" calcMode="linear"><mpath href="#lnT"/></animateMotion><animate attributeName="opacity" dur="4s" repeatCount="indefinite" values="1;1;0;0" keyTimes="0;.25;.26;1"/></circle>
      <circle className={at(reveal, 2)} r="4.2" fill="#ffb3a3"><animateMotion dur="4s" begin=".18s" repeatCount="indefinite" keyPoints="0;1;1" keyTimes="0;.25;1" calcMode="linear"><mpath href="#lnT"/></animateMotion><animate attributeName="opacity" dur="4s" begin=".18s" repeatCount="indefinite" values="1;1;0;0" keyTimes="0;.25;.26;1"/></circle>
      <circle className={at(reveal, 2)} r="4.2" fill="#ffb3a3"><animateMotion dur="4s" begin=".36s" repeatCount="indefinite" keyPoints="0;1;1" keyTimes="0;.25;1" calcMode="linear"><mpath href="#lnT"/></animateMotion><animate attributeName="opacity" dur="4s" begin=".36s" repeatCount="indefinite" values="1;1;0;0" keyTimes="0;.25;.26;1"/></circle>
      <circle className={at(reveal, 1)} r="4" fill="#f3d98f"><animateMotion dur="1s" repeatCount="indefinite"><mpath href="#lnSQL"/></animateMotion></circle>
      
      <circle className={at(reveal, 1)} r="3.8" fill="#f3d98f"><animateMotion dur="2.6s" repeatCount="indefinite"><mpath href="#lnWH"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="3.6" fill="#f3d98f"><animateMotion dur="3.4s" repeatCount="indefinite"><mpath href="#lnApp2"/></animateMotion></circle>
      
      <circle className={at(reveal, 1)} r="4.4" fill="#ffd2c9"><animateMotion dur=".7s" repeatCount="indefinite"><mpath href="#lnRT"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="4.4" fill="#ffd2c9"><animateMotion dur=".7s" begin=".35s" repeatCount="indefinite"><mpath href="#lnRT"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="4" fill="#ffd2c9"><animateMotion dur=".9s" repeatCount="indefinite"><mpath href="#lnApp3"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="4" fill="#ffd2c9"><animateMotion dur=".9s" begin=".3s" repeatCount="indefinite"><mpath href="#lnApp3"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="4" fill="#ffd2c9"><animateMotion dur=".9s" begin=".6s" repeatCount="indefinite"><mpath href="#lnApp3"/></animateMotion></circle>
      
      <circle className={at(reveal, 2)} r="4" fill="#c4e4d8"><animateMotion dur="1s" repeatCount="indefinite"><mpath href="#lnApp1"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="4" fill="#c4e4d8"><animateMotion dur="1s" begin=".5s" repeatCount="indefinite"><mpath href="#lnApp1"/></animateMotion></circle>
    </g>

    <text className={at(reveal, 2)} x="620" y="496" fontSize="16.5" fill="#a7b6ba" textAnchor="middle">Analyze at scale  ·  serve in real time  ·  <tspan fill="#ff8a73" fontWeight="600">one governed source of truth</tspan></text>
  
      </svg>
      <Legend items={LEGEND} end="Docs: synced tables, Lakehouse//RT (Public Preview)" />
    </>
  );
}
