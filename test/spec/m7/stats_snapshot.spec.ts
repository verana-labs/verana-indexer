// STATS-QRY-3 Count Accreditations and STATS-QRY-4 Get Stats Snapshot over every recording
import { countSuite, snapshotSuite } from './_checks_snapshot'
import { STATS_DATASETS } from './_datasets'
import { eachDataset } from './_fixture'

eachDataset('snap', STATS_DATASETS, (fx) => {
  snapshotSuite(fx)
  countSuite(fx)
})
