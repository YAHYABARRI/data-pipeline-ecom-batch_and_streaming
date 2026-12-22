import { statusTone, labelize } from '../lib/utils'

export function StatusBadge({ status, label }: { status: string; label?: string }) {
  return <span className={`inline-flex rounded-full px-2.5 py-1 text-xs font-bold ${statusTone(status)}`}>{label || labelize(status)}</span>
}
