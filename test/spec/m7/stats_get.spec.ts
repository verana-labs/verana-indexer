// STATS-QRY-1 Get Stats over every recording
import { getSuite } from './_checks_get'
import { STATS_DATASETS } from './_datasets'
import { eachDataset } from './_fixture'

eachDataset('get', STATS_DATASETS, getSuite)
