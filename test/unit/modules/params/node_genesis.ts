type State = Record<string, Record<string, unknown> | undefined>

// A recorded app_state with the module params in the shape of the node's genesis (proto/verana/*/v1/params.proto)
export function nodeGenesis(appState: unknown): State {
  const state = appState as State
  const params = (module: string): Record<string, unknown> => (state[module]?.params ?? {}) as Record<string, unknown>
  const withParams = (module: string, next: Record<string, unknown>) => ({ ...state[module], params: next })
  return {
    ...state,
    co: withParams('co', { corporation_creation_fee: '0' }),
    cs: withParams('cs', { ...params('cs'), credential_schema_creation_fee: '0' }),
    // parameters only: the recorded entries need the whole genesis around them
    de: { params: { vs_account_fee_period: '86400s' } },
    di: withParams('di', { digest_creation_fee: '0' }),
    ec: withParams('ec', { ecosystem_creation_fee: '0' }),
    gf: withParams('gf', { ...params('gf'), gf_document_creation_fee: '0' }),
    vs: withParams('vs', {
      vs_creation_fee: '0',
      vid_rotation_max_transition: '15552000s',
      vs_max_published_credentials: '100',
      vs_max_document_size: '1048576',
    }),
  }
}
