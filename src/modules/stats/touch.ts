import type { MetricWriter } from '../../core/types'

// The mark of an accreditation entry created by the block: it takes on the metrics its participation key already holds
export const ACCREDITATION_JOIN = 'ACCREDITATION_JOIN'

export function touchAccreditationJoin(writer: MetricWriter, entryId: number): void {
  writer.touch({ kind: ACCREDITATION_JOIN, id: entryId })
}
