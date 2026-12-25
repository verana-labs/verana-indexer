// STATS-QRY-2 Get Stats Range over every recording
import { rangeSuite } from './_checks_range'
import { STATS_DATASETS } from './_datasets'
import { eachDataset } from './_fixture'

eachDataset('range', STATS_DATASETS, rangeSuite)
