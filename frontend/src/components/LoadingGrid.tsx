export function LoadingGrid({ count = 6 }: { count?: number }) {
  return <div className="grid gap-5 sm:grid-cols-2 lg:grid-cols-3">{Array.from({ length: count }).map((_, index) => <div key={index} className="card h-80 animate-pulse bg-white/70" />)}</div>
}
