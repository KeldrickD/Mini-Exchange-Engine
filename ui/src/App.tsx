import { useEffect, useState } from 'react'
import { LatencySparklines } from './components/LatencySparklines'

type Health = { ok: boolean; halted?: boolean }
type SymbolInfo = { sym: string; best_bid: number | null; best_ask: number | null; spread: number | null }

function useWS(path: string, onMsg: (data: any) => void) {
  useEffect(() => {
    const url = (path.startsWith('ws') ? path : `ws://${location.host}${path}`)
    const ws = new WebSocket(url)
    ws.onmessage = (ev) => { try { onMsg(JSON.parse(ev.data)) } catch { /* non-JSON allowed */ } }
    return () => ws.close()
  }, [path, onMsg])
}

export default function App() {
  const [health, setHealth] = useState<Health | null>(null)
  const [symbols, setSymbols] = useState<SymbolInfo[]>([])
  const [tape, setTape] = useState<any[]>([])

  useEffect(() => { fetch('/api/health').then(r=>r.json()).then(setHealth) }, [])
  useEffect(() => {
    const id = setInterval(() => { fetch('/api/symbols').then(r=>r.json()).then(setSymbols) }, 800)
    return () => clearInterval(id)
  }, [])

  useWS('/ws/marketdata', (d) => setTape(prev => [d, ...prev].slice(0, 100)))

  async function halt(on: boolean) {
    await fetch('/api/admin/halt', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ on }) })
    const h = await (await fetch('/api/health')).json(); setHealth(h)
  }
  async function reloadRules() {
    await fetch('/api/admin/rules/reload', { method: 'POST' })
  }
  async function settleNow() {
    const r = await fetch('/api/settlement/trigger', { method: 'POST' }); const j = await r.json(); alert('Tx: ' + j.tx)
  }

  return (
    <div className="min-h-screen bg-slate-50">
      <header className="sticky top-0 z-10 bg-white border-b">
        <div className="mx-auto max-w-7xl px-4 py-3 flex items-center justify-between">
          <h1 className="text-lg font-semibold">Mini‑ATS Dashboard</h1>
          <div className="space-x-2">
            <button className="px-3 py-1.5 rounded bg-black text-white text-sm" onClick={() => halt(true)}>Halt</button>
            <button className="px-3 py-1.5 rounded bg-slate-800 text-white text-sm" onClick={() => halt(false)}>Resume</button>
            <button className="px-3 py-1.5 rounded bg-slate-700 text-white text-sm" onClick={reloadRules}>Reload Rules</button>
            <button className="px-3 py-1.5 rounded bg-indigo-600 text-white text-sm" onClick={settleNow}>Settle Now</button>
          </div>
        </div>
      </header>
      <main className="mx-auto max-w-7xl p-6 grid gap-6 grid-cols-12">
        <section className="col-span-12 grid grid-cols-3 gap-4">
          <Card label="Status" value={health?.ok ? 'OK' : '…'} />
          <Card label="Halted" value={String(health?.halted ?? false)} />
          <Card label="Symbols" value={symbols.length} />
        </section>

        <section className="col-span-8 bg-white border rounded-2xl p-4 shadow-sm">
          <h2 className="font-medium mb-2">Live Tape</h2>
          <div className="h-80 overflow-auto">
            <table className="w-full text-sm">
              <thead><tr className="text-left text-slate-500"><th>Type</th><th>Data</th></tr></thead>
              <tbody>
                {tape.map((r, i) => (
                  <tr key={i} className="border-t"><td className="py-1">{typeof r === 'string' ? 'Book' : (r.qty ? 'Trade' : 'Event')}</td><td><code className="text-xs">{typeof r === 'string' ? r : JSON.stringify(r)}</code></td></tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        <section className="col-span-4 bg-white border rounded-2xl p-4 shadow-sm">
          <h2 className="font-medium mb-2">Symbols</h2>
          <table className="w-full text-sm">
            <thead><tr className="text-left text-slate-500"><th>Symbol</th><th>Bid</th><th>Ask</th><th>Spread</th></tr></thead>
            <tbody>
              {symbols.map(s => (
                <tr key={s.sym} className="border-t"><td className="py-1 font-semibold">{s.sym}</td><td>{s.best_bid ?? '—'}</td><td>{s.best_ask ?? '—'}</td><td>{s.spread ?? '—'}</td></tr>
              ))}
            </tbody>
          </table>
        </section>
        <LatencySparklines className="col-span-12" />
      </main>
    </div>
  )
}

function Card({ label, value }: { label: string; value: any }) {
  return (
    <div className="bg-white border rounded-2xl p-4 shadow-sm">
      <div className="text-xs uppercase text-slate-500">{label}</div>
      <div className="text-2xl font-semibold mt-1">{String(value)}</div>
    </div>
  )
}


