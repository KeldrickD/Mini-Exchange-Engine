import { useEffect, useState } from 'react'
import { LineChart, Line, XAxis, YAxis, Tooltip, ResponsiveContainer } from 'recharts'

type LatSummary = { p50:number; p95:number; p99:number; orders:number; trades:number; rejects:number }

export function LatencySparklines({ className='' }: { className?: string }) {
  const [data, setData] = useState<{t:number;p50:number;p95:number}[]>([])
  useEffect(() => {
    let t:any
    const pull = async () => {
      const j: LatSummary = await fetch('/api/metrics/summary').then(r=>r.json())
      setData(d => [...d.slice(-59), { t: Date.now(), p50: j.p50, p95: j.p95 }])
      t = setTimeout(pull, 1000)
    }
    pull()
    return () => clearTimeout(t)
  }, [])
  return (
    <section className={`bg-white border rounded-2xl p-4 shadow-sm ${className}`}>
      <div className="flex items-center justify-between mb-2">
        <h2 className="font-medium">Match Latency (µs)</h2>
        <small className="text-slate-500">p50 / p95</small>
      </div>
      <div className="h-40">
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={data}>
            <XAxis dataKey="t" hide />
            <YAxis width={40} />
            <Tooltip formatter={(v)=>[v,'µs']} labelFormatter={()=>''}/>
            <Line type="monotone" dataKey="p50" dot={false} strokeWidth={1.75}/>
            <Line type="monotone" dataKey="p95" dot={false} strokeWidth={1.75}/>
          </LineChart>
        </ResponsiveContainer>
      </div>
    </section>
  )
}


