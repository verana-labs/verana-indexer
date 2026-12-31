// INDEXER-QRY-4 Get Indexer Snapshot over the recordings with participations or ecosystems
import { indexerSnapshotSuite } from './_checks_indexer'
import { SNAPSHOT_DATASETS } from './_datasets'
import { eachDataset } from './_fixture'

eachDataset('indexer', SNAPSHOT_DATASETS, indexerSnapshotSuite)
