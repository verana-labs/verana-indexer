// STATS-QRY-5 List Most Active Entities over the recordings that hold exchanges
import { mostActiveSuite } from './_checks_range'
import { RANKING_DATASETS } from './_datasets'
import { eachDataset } from './_fixture'

eachDataset('active', RANKING_DATASETS, mostActiveSuite)
