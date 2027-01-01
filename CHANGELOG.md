# Changelog

## [5.0.0](https://github.com/verana-labs/verana-indexer/compare/v4.0.0...v5.0.0) (2027-01-01)


### ⚠ BREAKING CHANGES

* the indexer implements the v5 specifications. The v4 API and the v4 database are not supported; start from an empty database.

### Features

* port the indexer to the v5 specification ([#494](https://github.com/verana-labs/verana-indexer/issues/494)) ([97f03ba](https://github.com/verana-labs/verana-indexer/commit/97f03ba1b51557d2a0d781a0eff0a741bf5c5772))


### Bug Fixes

* v4 database check, fetch memory and fee grant revocations ([#499](https://github.com/verana-labs/verana-indexer/issues/499)) ([91313a0](https://github.com/verana-labs/verana-indexer/commit/91313a0a60fdc01eb058d2cad1978d0c59d2dca4))

## [3.2.0](https://github.com/verana-labs/verana-indexer/compare/v3.1.0...v3.2.0) (2026-12-17)


### Features

* support ML-DSA-65 signatures through verre 0.4.3 ([#495](https://github.com/verana-labs/verana-indexer/issues/495)) ([508a141](https://github.com/verana-labs/verana-indexer/commit/508a141d63146a7c9b65901b2227c30ab2bd5682))

## [3.1.0](https://github.com/verana-labs/verana-indexer/compare/v3.0.1...v3.1.0) (2026-12-09)


### Features

* **chart:** make external Redis and PostgreSQL configurable ([#493](https://github.com/verana-labs/verana-indexer/issues/493)) ([52cc3c4](https://github.com/verana-labs/verana-indexer/commit/52cc3c434b074b053cabd0279d1f8a17e94076be))
* **charts:** publish the public route as an HTTPRoute when asked ([#487](https://github.com/verana-labs/verana-indexer/issues/487)) ([397d39f](https://github.com/verana-labs/verana-indexer/commit/397d39f0e342344b09db7c72cd38e039e07a339f))
* ML-DSA support with verre 0.4.2 ([#488](https://github.com/verana-labs/verana-indexer/issues/488)) ([ccd2769](https://github.com/verana-labs/verana-indexer/commit/ccd276932169ac4a088e629589d4fb8e376d48c9))


### Bug Fixes

* **params:** seed module params only from the chain genesis ([#491](https://github.com/verana-labs/verana-indexer/issues/491)) ([af69a37](https://github.com/verana-labs/verana-indexer/commit/af69a3791f75ca37da5419ac11dd70fe86c2abdc))
* **resolver:** cache JSON Schema Credential fetches when building presentations ([#492](https://github.com/verana-labs/verana-indexer/issues/492)) ([f84a36b](https://github.com/verana-labs/verana-indexer/commit/f84a36bb520267cd5a1cc45e59df6fad5dcfa146))
* **status:** resume the indexer after a transient 5xx from the RPC node ([#490](https://github.com/verana-labs/verana-indexer/issues/490)) ([b1edf82](https://github.com/verana-labs/verana-indexer/commit/b1edf82b204945ee6093c0370f0a980676377d6d))

## [3.0.1](https://github.com/verana-labs/verana-indexer/compare/v3.0.0...v3.0.1) (2026-11-19)


### Bug Fixes

* close the gaps from [#484](https://github.com/verana-labs/verana-indexer/issues/484) (long DIDs, reindex prepare, replaced CGF documents, GF ids) ([#485](https://github.com/verana-labs/verana-indexer/issues/485)) ([13dab0a](https://github.com/verana-labs/verana-indexer/commit/13dab0a611a19dd551dea40fd02082a82e1e9f54))
* **ec:** keep height sync running on long language tags and replaced EGF documents ([#483](https://github.com/verana-labs/verana-indexer/issues/483)) ([a4d5197](https://github.com/verana-labs/verana-indexer/commit/a4d5197def969733e8575a957d8dbf9c56e17af2))
* **sync:** close the silent data-loss gaps from [#478](https://github.com/verana-labs/verana-indexer/issues/478) ([#479](https://github.com/verana-labs/verana-indexer/issues/479)) ([995fedf](https://github.com/verana-labs/verana-indexer/commit/995fedf1ca271527d89c4d1afc6f1eaf3e2836a4))

## [3.0.0](https://github.com/verana-labs/verana-indexer/compare/v2.1.0...v3.0.0) (2026-11-10)


### ⚠ BREAKING CHANGES

* **xr:** spec-compliant validity_duration, block-time getPrice expiry, working rate indexing ([#474](https://github.com/verana-labs/verana-indexer/issues/474))

### Bug Fixes

* **events:** emit VPR events for Msgs executed by group proposals ([#475](https://github.com/verana-labs/verana-indexer/issues/475)) ([a37684c](https://github.com/verana-labs/verana-indexer/commit/a37684c52298f3b5b42f2cafb34c143bb2db80b8))
* open mode available actions ([#470](https://github.com/verana-labs/verana-indexer/issues/470)) ([c3614bc](https://github.com/verana-labs/verana-indexer/commit/c3614bc140d61c715ceb200fa7e5dee59a013647))
* **pp:** scope pending/flat to the validator queue per IDX-PP-QRY-5 ([#477](https://github.com/verana-labs/verana-indexer/issues/477)) ([8bc6de1](https://github.com/verana-labs/verana-indexer/commit/8bc6de1f87a226c695fd8ba0def4ebe434c8d0e8))
* **sync:** retry height-pinned ledger queries and fail the block instead of dropping state ([#473](https://github.com/verana-labs/verana-indexer/issues/473)) ([d93c40e](https://github.com/verana-labs/verana-indexer/commit/d93c40e9867e73e2dbc72b591af84222d5fa4918))
* **xr:** spec-compliant validity_duration, block-time getPrice expiry, working rate indexing ([#474](https://github.com/verana-labs/verana-indexer/issues/474)) ([b9c4ebf](https://github.com/verana-labs/verana-indexer/commit/b9c4ebfbd27e49cd146e0099a93538f153b6d09e))

## [2.1.0](https://github.com/verana-labs/verana-indexer/compare/v2.0.0...v2.1.0) (2026-10-20)


### Features

* **deps:** upgrade @verana-labs/verana-types to 0.10.5 ([#440](https://github.com/verana-labs/verana-indexer/issues/440)) ([870b53f](https://github.com/verana-labs/verana-indexer/commit/870b53f12cc59392037bab7e47e6b278a5081662))


### Bug Fixes

* **api:** echo the resolved block as block_height on every non-list method ([#453](https://github.com/verana-labs/verana-indexer/issues/453)) ([1aa38d6](https://github.com/verana-labs/verana-indexer/commit/1aa38d6d915eaa3cfa265109c855db91be8203ea))
* close the grouped v4 API contract gaps against the spec ([#458](https://github.com/verana-labs/verana-indexer/issues/458)) ([c098ec9](https://github.com/verana-labs/verana-indexer/commit/c098ec97aa8e33edd01891e37df17d0af97d0b09))
* **cs:** honour At-Block-Height on GET /v4/credential-schema/js/{id} ([#437](https://github.com/verana-labs/verana-indexer/issues/437)) ([cde3083](https://github.com/verana-labs/verana-indexer/commit/cde308348bf1bdddde02c35e63059171277bbad2))
* **de:** gate only_active on the Participant entry and drop remaining_fee_spend from VSOA records ([#441](https://github.com/verana-labs/verana-indexer/issues/441)) ([7c6ce71](https://github.com/verana-labs/verana-indexer/commit/7c6ce71a9d42c15f94f51ffad0066b83b5320313))
* **de:** re-read authorizations on operator_authorization_updated and vs_operator_authorization_updated ([#443](https://github.com/verana-labs/verana-indexer/issues/443)) ([1053083](https://github.com/verana-labs/verana-indexer/commit/105308343a62c9c26fd530abd862153713c9a192))
* **ec:** index EGF versions added through the gf module ([#452](https://github.com/verana-labs/verana-indexer/issues/452)) ([aafbca8](https://github.com/verana-labs/verana-indexer/commit/aafbca850ffa049fdf8011a0e20e840273074943))
* **pp:** derive participant_state by the spec priority table ([#462](https://github.com/verana-labs/verana-indexer/issues/462)) ([9fd9248](https://github.com/verana-labs/verana-indexer/commit/9fd9248968f4ce1f40abecead3442ee6369c5fb7))
* **pp:** include issuer ancestors in find beneficiaries when a verifier is given ([#461](https://github.com/verana-labs/verana-indexer/issues/461)) ([2f9a6fc](https://github.com/verana-labs/verana-indexer/commit/2f9a6fcf926d8f6b1bd5dfa0310e6f4c9015e419))
* **pp:** offer validator revoke and effective-until only on active entries, any op_state ([#464](https://github.com/verana-labs/verana-indexer/issues/464)) ([1d17b85](https://github.com/verana-labs/verana-indexer/commit/1d17b852465b544a3c3192e0c5020deaa117e57f))
* **pp:** resolve participant count aggregates from the counter log ([#456](https://github.com/verana-labs/verana-indexer/issues/456)) ([b8e2e08](https://github.com/verana-labs/verana-indexer/commit/b8e2e084ff8a121c563d04c34434a8e343651800))
* resolve cumulative_participants from the counter log ([#446](https://github.com/verana-labs/verana-indexer/issues/446)) ([#454](https://github.com/verana-labs/verana-indexer/issues/454)) ([64875d2](https://github.com/verana-labs/verana-indexer/commit/64875d25b5766af8c0a64f14a106ce565ec592d9))
* **resolver:** fetch a fresh DID document on every evaluation block ([#438](https://github.com/verana-labs/verana-indexer/issues/438)) ([d1c364d](https://github.com/verana-labs/verana-indexer/commit/d1c364dd74516240cba631fe9609010520b6d0cb))
* **trqp:** evaluate against the latest indexed block and scope recognition at the evaluation instant ([#467](https://github.com/verana-labs/verana-indexer/issues/467)) ([ec70f93](https://github.com/verana-labs/verana-indexer/commit/ec70f93f871ab4e2e8113581093150cb93deef4d))
* **trqp:** validate the context.session_id window ([#466](https://github.com/verana-labs/verana-indexer/issues/466)) ([1174c4c](https://github.com/verana-labs/verana-indexer/commit/1174c4c3fd99ae74b36b7025c7a0074daea200a1))
* upgrade verana types ([#457](https://github.com/verana-labs/verana-indexer/issues/457)) ([5e2dffa](https://github.com/verana-labs/verana-indexer/commit/5e2dffa40e1167f47bd7a690688a2edb3dcde363))
* validate every datetime query parameter against the normative encoding ([#463](https://github.com/verana-labs/verana-indexer/issues/463)) ([a71c443](https://github.com/verana-labs/verana-indexer/commit/a71c443757d6b5b2031bce5b71e3733d4aa1395c))
* verre upgrade ([#455](https://github.com/verana-labs/verana-indexer/issues/455)) ([5f52e5e](https://github.com/verana-labs/verana-indexer/commit/5f52e5e1f154fc8be1da3b1a1a0d63a6bd15ba4f))

## [2.0.0](https://github.com/verana-labs/verana-indexer/compare/v1.3.1...v2.0.0) (2026-09-10)


### ⚠ BREAKING CHANGES

* 

### Features

* acknowledge processed subscribe on both WebSocket channels ([#410](https://github.com/verana-labs/verana-indexer/issues/410)) ([a4647a9](https://github.com/verana-labs/verana-indexer/commit/a4647a9a44a31eb81cdb55be8cfe41fc2aae1ada))
* add snapshot endpoint for initial sync ([#238](https://github.com/verana-labs/verana-indexer/issues/238)) ([56dfda5](https://github.com/verana-labs/verana-indexer/commit/56dfda5fc478a49d6255e1951a0f2164d7fdad7a))
* add support for v4 verifiable transactions in indexer ([#220](https://github.com/verana-labs/verana-indexer/issues/220)) ([11083fc](https://github.com/verana-labs/verana-indexer/commit/11083fc0d69058ac3a3baa9abba8bab01f74f2a0))
* add trustData summary/full/null to TR and Perm APIs ([#228](https://github.com/verana-labs/verana-indexer/issues/228)) ([709b4b1](https://github.com/verana-labs/verana-indexer/commit/709b4b111c2ed3a553e8c882c5f7ea66b8f10e52))
* align cs methods to v4 ([#315](https://github.com/verana-labs/verana-indexer/issues/315)) ([80e30bd](https://github.com/verana-labs/verana-indexer/commit/80e30bd144fb09647046af9814a57475c1c9ab2d))
* align ecosystem methods to v4 ([#312](https://github.com/verana-labs/verana-indexer/issues/312)) ([f7a7fc0](https://github.com/verana-labs/verana-indexer/commit/f7a7fc00008eaac755b434d0fdea0915d62bb5f5))
* align IDX-INDEXER-QRY-6 list indexer events to v4 ([#305](https://github.com/verana-labs/verana-indexer/issues/305)) ([2b7a281](https://github.com/verana-labs/verana-indexer/commit/2b7a2812cba8ab3f1cee764ff2aed468d91bc288))
* align participant methods to v4 ([#319](https://github.com/verana-labs/verana-indexer/issues/319)) ([2f57bfe](https://github.com/verana-labs/verana-indexer/commit/2f57bfeb352e7ab553aa40ea924f989ba7d0e0a8))
* align trust deposit methods ([#321](https://github.com/verana-labs/verana-indexer/issues/321)) ([80d8d16](https://github.com/verana-labs/verana-indexer/commit/80d8d16ada9fd8faa809ae47577f87ca02ea87bf))
* blockTime on the subscribed acknowledgement ([#416](https://github.com/verana-labs/verana-indexer/issues/416)) ([04e68e7](https://github.com/verana-labs/verana-indexer/commit/04e68e745b5b67052647869d4f1dbd84b0dd1f04))
* complete ecsCredentials entries (id, digestJCS, issuedAtTime) ([#387](https://github.com/verana-labs/verana-indexer/issues/387)) ([6f9704a](https://github.com/verana-labs/verana-indexer/commit/6f9704aa4056bc92685558353015f4535117e6f3))
* consume expiresAtTime from verre 0.4.0 via IRegistryAdapter ([#383](https://github.com/verana-labs/verana-indexer/issues/383)) ([e488454](https://github.com/verana-labs/verana-indexer/commit/e488454700974cd64ed3a039ae93f95b776386de))
* corporation id model ([#283](https://github.com/verana-labs/verana-indexer/issues/283)) ([d0f5152](https://github.com/verana-labs/verana-indexer/commit/d0f5152d289c8bd0c26aa04e27a05112fb3e2e8b))
* corporation-typed participant filter on ecosystem and schema lists ([#401](https://github.com/verana-labs/verana-indexer/issues/401)) ([c2b293a](https://github.com/verana-labs/verana-indexer/commit/c2b293a572650b419c66e01345d486983b6088b1))
* **de:** expose the delegation checkpoint height on the authorization queries ([#427](https://github.com/verana-labs/verana-indexer/issues/427)) ([5e93984](https://github.com/verana-labs/verana-indexer/commit/5e93984d1c59bd9fb8c1948757f67761bfe3afbd))
* **de:** implement IDX-DE-QRY-5 list fee grants ([#396](https://github.com/verana-labs/verana-indexer/issues/396)) ([2c9c289](https://github.com/verana-labs/verana-indexer/commit/2c9c28916eb2dd32be683bfa2a436572165f61ec))
* ecosystem_id on participant responses and list filter (IDX-PP-QRY-1/2) ([#398](https://github.com/verana-labs/verana-indexer/issues/398)) ([78ed393](https://github.com/verana-labs/verana-indexer/commit/78ed393e9ebb091eab54c542a6cd027ac65b538c))
* group module for Corporation-anchored x/group state (IDX-GR-QRY-1..5) ([#403](https://github.com/verana-labs/verana-indexer/issues/403)) ([adb2cb9](https://github.com/verana-labs/verana-indexer/commit/adb2cb99a3658dee8dafce80c373d410a7e992c5))
* idx xr qry 2 list exchange rates ([#300](https://github.com/verana-labs/verana-indexer/issues/300)) ([08a7e9a](https://github.com/verana-labs/verana-indexer/commit/08a7e9a2b99edb281487bd8e69645f701e158863))
* implement idx de qry 1 list operator authorizations ([#332](https://github.com/verana-labs/verana-indexer/issues/332)) ([ee4f37e](https://github.com/verana-labs/verana-indexer/commit/ee4f37ebd7636d41427641e37ddaa22e2ab29a35))
* implement idx de qry 2 ([#333](https://github.com/verana-labs/verana-indexer/issues/333)) ([ad4902e](https://github.com/verana-labs/verana-indexer/commit/ad4902eb7765d778bbec4445fe672aeec409e337))
* implement idx de qry 3 get operator authorization ([#331](https://github.com/verana-labs/verana-indexer/issues/331)) ([8a509eb](https://github.com/verana-labs/verana-indexer/commit/8a509eb2d15ff11b45beb99cd602ac101d37c76a))
* implement idx de qry 4 ([#335](https://github.com/verana-labs/verana-indexer/issues/335)) ([d652076](https://github.com/verana-labs/verana-indexer/commit/d6520760af3171110206c15bbd539f252b318dc8))
* implement idx di qry 1 get digest ([#308](https://github.com/verana-labs/verana-indexer/issues/308)) ([f00e1f3](https://github.com/verana-labs/verana-indexer/commit/f00e1f31b21fc0abe0a3e5214c68fd30fd3090b2))
* implement idx qry 3 ([#292](https://github.com/verana-labs/verana-indexer/issues/292)) ([c16ad1c](https://github.com/verana-labs/verana-indexer/commit/c16ad1c12f0b95eee62aa5a3bcec35494ad505b9))
* implement idx trqp qry 1 ([#353](https://github.com/verana-labs/verana-indexer/issues/353)) ([86cc1ed](https://github.com/verana-labs/verana-indexer/commit/86cc1ed27815a8b4ede7bf0b6f3bfd60a84d9707))
* implement idx trqp qry 2 trqp recognize ([#354](https://github.com/verana-labs/verana-indexer/issues/354)) ([145dd31](https://github.com/verana-labs/verana-indexer/commit/145dd31cd627a3092c7a3f476b4e64811630621c))
* implement idx vt qry 2 verifiable trust list changes ([#288](https://github.com/verana-labs/verana-indexer/issues/288)) ([05e72cf](https://github.com/verana-labs/verana-indexer/commit/05e72cfd89f0e7b797bf9026cacf396a09eac7a3))
* implement idx vt sub 1 verifiable trust subscribe changes ([#286](https://github.com/verana-labs/verana-indexer/issues/286)) ([7a173d8](https://github.com/verana-labs/verana-indexer/commit/7a173d85f8ca50b99cdbae25c5e88ddd71940937))
* implement IDX-CO-QRY-1 get corporation ([#256](https://github.com/verana-labs/verana-indexer/issues/256)) ([#303](https://github.com/verana-labs/verana-indexer/issues/303)) ([c5a0e31](https://github.com/verana-labs/verana-indexer/commit/c5a0e315e8be815b1c8d1a4dc5e2554ec893adb2))
* implement IDX-CO-QRY-2 list corporations ([#257](https://github.com/verana-labs/verana-indexer/issues/257)) ([#306](https://github.com/verana-labs/verana-indexer/issues/306)) ([50acc54](https://github.com/verana-labs/verana-indexer/commit/50acc541b00ee9648504be86b499fc08a53038b6))
* implement IDX-CO-QRY-3 get corporation params ([#258](https://github.com/verana-labs/verana-indexer/issues/258)) ([#313](https://github.com/verana-labs/verana-indexer/issues/313)) ([f1c23c9](https://github.com/verana-labs/verana-indexer/commit/f1c23c9440000e79f5b1ee5163440aba4667b48d))
* implement IDX-CO-QRY-4 get corporation history ([#259](https://github.com/verana-labs/verana-indexer/issues/259)) ([#316](https://github.com/verana-labs/verana-indexer/issues/316)) ([12e1353](https://github.com/verana-labs/verana-indexer/commit/12e1353d695ff4fd122f5f0588d6f451bdc626d3))
* implement IDX-GF-QRY-1 get governance framework version ([#261](https://github.com/verana-labs/verana-indexer/issues/261)) ([#322](https://github.com/verana-labs/verana-indexer/issues/322)) ([f082a7f](https://github.com/verana-labs/verana-indexer/commit/f082a7fed9071b4a870620642a5e2420d7cfdd41))
* implement IDX-GF-QRY-2 list governance framework versions ([#262](https://github.com/verana-labs/verana-indexer/issues/262)) ([#330](https://github.com/verana-labs/verana-indexer/issues/330)) ([d339e53](https://github.com/verana-labs/verana-indexer/commit/d339e53e339f92b030567fc8a146283e93e103cb))
* implement IDX-INDEXER-SUB-1 Subscribe Indexer Events ([#247](https://github.com/verana-labs/verana-indexer/issues/247)) ([f83ec7b](https://github.com/verana-labs/verana-indexer/commit/f83ec7b81d015b0099fe2674f305f678f86620ce))
* implement IDX-VT-QRY-1 resolve endpoint ([#249](https://github.com/verana-labs/verana-indexer/issues/249)) ([6263584](https://github.com/verana-labs/verana-indexer/commit/62635840a755aaa179b4957ad36d4d8185b27698))
* implement IDX-VT-QRY-3 ([#291](https://github.com/verana-labs/verana-indexer/issues/291)) ([84e3845](https://github.com/verana-labs/verana-indexer/commit/84e384599a403e02b797f1e6f8089ab448160ab8))
* implemented IDX-XR-QRY-1 ([#299](https://github.com/verana-labs/verana-indexer/issues/299)) ([047fdd5](https://github.com/verana-labs/verana-indexer/commit/047fdd5f5432b9d0768581f6185cd2f342e63fe0))
* move all endpoint to v4 ([#307](https://github.com/verana-labs/verana-indexer/issues/307)) ([892607f](https://github.com/verana-labs/verana-indexer/commit/892607f93b2f81a2f26c066a0a933359bfc2e7f1))
* normalize credential schema history storage ([#417](https://github.com/verana-labs/verana-indexer/issues/417)) ([af7a451](https://github.com/verana-labs/verana-indexer/commit/af7a451c7b90c19518c28086457464c4f75768fd))
* **pagination:** implement limit, min_id and max_id across list and history methods ([#340](https://github.com/verana-labs/verana-indexer/issues/340)) ([4143964](https://github.com/verana-labs/verana-indexer/commit/4143964886f5c11132b93b56d4d0923b22a88313))
* policy_address filter on list corporations (IDX-CO-QRY-2) ([#397](https://github.com/verana-labs/verana-indexer/issues/397)) ([53421cd](https://github.com/verana-labs/verana-indexer/commit/53421cdfe92353783be0e03485f406259ad3bf17))
* remove mx reputation module ([#237](https://github.com/verana-labs/verana-indexer/issues/237)) ([2769445](https://github.com/verana-labs/verana-indexer/commit/2769445d4adf22edbfc8cc4914a1edb17f447533))
* scope pending flat by corporation_id (IDX-PP-QRY-5) ([#399](https://github.com/verana-labs/verana-indexer/issues/399)) ([0fb66c8](https://github.com/verana-labs/verana-indexer/commit/0fb66c8f58e2cdf27b1884d2ad8eac19f322f140))
* standard list filters gaps with current v4 spec ([#343](https://github.com/verana-labs/verana-indexer/issues/343)) ([825f277](https://github.com/verana-labs/verana-indexer/commit/825f277cfe6c7afd8a2b73d8ecf619c91d168c95))
* **stats:** add GET /v4/stats/snapshot and ecosystem metric columns ([#433](https://github.com/verana-labs/verana-indexer/issues/433)) ([306d3dc](https://github.com/verana-labs/verana-indexer/commit/306d3dc6dabecb9a7ac1ed17f6ebe27c5d4dc439))
* support DI proofs ([#429](https://github.com/verana-labs/verana-indexer/issues/429)) ([e9935c9](https://github.com/verana-labs/verana-indexer/commit/e9935c937667d51b4faca1e7bb7ca771186feba5))
* update trust data response ([#341](https://github.com/verana-labs/verana-indexer/issues/341)) ([7d529d3](https://github.com/verana-labs/verana-indexer/commit/7d529d38bb6e935488f288232b5c015c0e019978))
* upgrade verana types ([#250](https://github.com/verana-labs/verana-indexer/issues/250)) ([31a2c97](https://github.com/verana-labs/verana-indexer/commit/31a2c97062ec5daf79145cd10c026df39e3ff88d))
* wire trust evaluation to verre 0.4.0 ([#404](https://github.com/verana-labs/verana-indexer/issues/404)) ([5b71135](https://github.com/verana-labs/verana-indexer/commit/5b71135b594dc8d76c4267ae33f239a11cc70559))


### Bug Fixes

* align idx indexer qry 4 ([#342](https://github.com/verana-labs/verana-indexer/issues/342)) ([73e99d5](https://github.com/verana-labs/verana-indexer/commit/73e99d57159d3ea1723a6239ed2eecde381471ef))
* align idx metrics qry 1 get global metrics with v4 ([#290](https://github.com/verana-labs/verana-indexer/issues/290)) ([d6c46c3](https://github.com/verana-labs/verana-indexer/commit/d6c46c30212857f29c69e481bafd7708f439392a))
* align snapshot with spec ([#287](https://github.com/verana-labs/verana-indexer/issues/287)) ([6999a53](https://github.com/verana-labs/verana-indexer/commit/6999a53fe96c7b45420614132106fa778b9fd794))
* align the v4 resolve response with the spec ([#424](https://github.com/verana-labs/verana-indexer/issues/424)) ([19779a2](https://github.com/verana-labs/verana-indexer/commit/19779a227824373005b5725f6e03d13783491f74))
* anchor participant_state evaluation to block time instead of wall clock ([#409](https://github.com/verana-labs/verana-indexer/issues/409)) ([c8bd477](https://github.com/verana-labs/verana-indexer/commit/c8bd477d12dcf1945af76cd759d2d7a3b71de71d))
* change history written at block ([#364](https://github.com/verana-labs/verana-indexer/issues/364)) ([36727da](https://github.com/verana-labs/verana-indexer/commit/36727da3a49ec0487ad84f0eb19902be0b07aeba))
* **co:** activate GF versions from chain events to prevent EGF wedge ([#422](https://github.com/verana-labs/verana-indexer/issues/422)) ([9847240](https://github.com/verana-labs/verana-indexer/commit/98472402e1f2dab03738266d2d76dd397e0d0e35))
* crawler pauses permanently ([#366](https://github.com/verana-labs/verana-indexer/issues/366)) ([5286849](https://github.com/verana-labs/verana-indexer/commit/5286849fd3b23880a336bd756e1e3d415a169ab2))
* **de:** delete the authorization row when the chain reports it NotFound ([#430](https://github.com/verana-labs/verana-indexer/issues/430)) ([c96cc39](https://github.com/verana-labs/verana-indexer/commit/c96cc391a5c76f0f8d3f54df94b30eed0e54d3f3))
* **de:** honour period in only_active on operator and VS-operator lists ([#434](https://github.com/verana-labs/verana-indexer/issues/434)) ([38bd469](https://github.com/verana-labs/verana-indexer/commit/38bd469bb6bebfd8d4ed680db3f4a2270093b76b))
* delegation authorization events missing ([#324](https://github.com/verana-labs/verana-indexer/issues/324)) ([5dfd4cb](https://github.com/verana-labs/verana-indexer/commit/5dfd4cbce110ebc4918792ef6ddcdd83dc55df95))
* drop FeeGrant fields from OperatorAuthorization responses (IDX-DE-QRY-1/3) ([#400](https://github.com/verana-labs/verana-indexer/issues/400)) ([564f3ea](https://github.com/verana-labs/verana-indexer/commit/564f3ea49dd3469b4babbb45fb983010e8c55754))
* ecs ecosystem allowlist per wl ecs ([#329](https://github.com/verana-labs/verana-indexer/issues/329)) ([af809bb](https://github.com/verana-labs/verana-indexer/commit/af809bb133b77a342a6bce4e7946ab7b1fde25ef))
* emit one ws block message per processed block ([#367](https://github.com/verana-labs/verana-indexer/issues/367)) ([e7d1e27](https://github.com/verana-labs/verana-indexer/commit/e7d1e27b37b813f60248206ba51c8942b1532686))
* extention files problems ([#336](https://github.com/verana-labs/verana-indexer/issues/336)) ([4ca8c57](https://github.com/verana-labs/verana-indexer/commit/4ca8c571faf57f5ac76cfd5716f660294bfa723c))
* **feegrant:** handle set_feegrant events from group-executed grants ([#426](https://github.com/verana-labs/verana-indexer/issues/426)) ([b6dd673](https://github.com/verana-labs/verana-indexer/commit/b6dd673816a4a1b5b40bee49185ab76df4927495))
* filter listParticipants by effective range for when ([#382](https://github.com/verana-labs/verana-indexer/issues/382)) ([97ec5f7](https://github.com/verana-labs/verana-indexer/commit/97ec5f7ec441a90f93adf7c76ef80acd3c9843fe))
* get node and cosmos sdk version ([#337](https://github.com/verana-labs/verana-indexer/issues/337)) ([3b7cd3a](https://github.com/verana-labs/verana-indexer/commit/3b7cd3a030aea7f2f4fe600bb33dc8b956b0c742))
* idx qry 6 wrong filtering parameters ([#351](https://github.com/verana-labs/verana-indexer/issues/351)) ([780fea5](https://github.com/verana-labs/verana-indexer/commit/780fea5e095133d152165e7454d886f696b03e97))
* improve event replay for pre-existing DIDs ([#242](https://github.com/verana-labs/verana-indexer/issues/242)) ([d785a36](https://github.com/verana-labs/verana-indexer/commit/d785a367b9ede3ade8266e8d3ad7fae2ea19aa30))
* include burn_ecosystem_slashed_trust_deposit on trust deposit ([#350](https://github.com/verana-labs/verana-indexer/issues/350)) ([cab6457](https://github.com/verana-labs/verana-indexer/commit/cab64571528ff953ef99ed8f83a29415a5770b17))
* include entity id based on db query ([#248](https://github.com/verana-labs/verana-indexer/issues/248)) ([9b8056d](https://github.com/verana-labs/verana-indexer/commit/9b8056d88aef5cf547b8306ab35e44d1c0d8633a))
* include resolve corporation object only when the DID is the Corporation's own ([#423](https://github.com/verana-labs/verana-indexer/issues/423)) ([a340fba](https://github.com/verana-labs/verana-indexer/commit/a340fba1c890f8aa35f94f09ff5cb8d5958b361c))
* list changes endpoint ([#363](https://github.com/verana-labs/verana-indexer/issues/363)) ([4a99bc4](https://github.com/verana-labs/verana-indexer/commit/4a99bc450eb7eb005f637c95b48f09f003d0ca85))
* make find beneficiaries participant ids conditional ([#402](https://github.com/verana-labs/verana-indexer/issues/402)) ([a7e4754](https://github.com/verana-labs/verana-indexer/commit/a7e475466878384dc6dd33a40ca71127efc44120))
* missing indexer events ([#311](https://github.com/verana-labs/verana-indexer/issues/311)) ([c112173](https://github.com/verana-labs/verana-indexer/commit/c112173726b3c7cbcbf55c6a3426d0aeb95caf59))
* outdated websocket event documentation in openapi ([#352](https://github.com/verana-labs/verana-indexer/issues/352)) ([0c7f763](https://github.com/verana-labs/verana-indexer/commit/0c7f7631cecf7a03d19ffa8efc1d55b3db33300d))
* parse colon-form vpr schema refs in the registry adapter ([#375](https://github.com/verana-labs/verana-indexer/issues/375)) ([21e1c63](https://github.com/verana-labs/verana-indexer/commit/21e1c6332526967484386dce4efa2cc4368ad86b))
* participant events carry the participant DID and corporation id ([#380](https://github.com/verana-labs/verana-indexer/issues/380)) ([8946db8](https://github.com/verana-labs/verana-indexer/commit/8946db84f9818fc55ea6084de7bb7a9259ffc77d))
* persisted trust core idx vt eval 5 ([#377](https://github.com/verana-labs/verana-indexer/issues/377)) ([cc7ea97](https://github.com/verana-labs/verana-indexer/commit/cc7ea97ac1dcdd22a51b07712111e5b02d62e8c6))
* raise default DB storage to 20Gi and add storage sizing docs ([#419](https://github.com/verana-labs/verana-indexer/issues/419)) ([fa04a03](https://github.com/verana-labs/verana-indexer/commit/fa04a03fe96daa1231bcfd69efac8f24631e4558))
* re evaluation triggers ([#373](https://github.com/verana-labs/verana-indexer/issues/373)) ([9692c4c](https://github.com/verana-labs/verana-indexer/commit/9692c4c2a9f3f39a0077f8eb19030795bbb1dcf3))
* re-run build ([690b978](https://github.com/verana-labs/verana-indexer/commit/690b9785570049e2c937719c78eb569095d3f800))
* remove codefish semantic release ([#298](https://github.com/verana-labs/verana-indexer/issues/298)) ([99c2703](https://github.com/verana-labs/verana-indexer/commit/99c270339e79a487b890f8e63bb79f10561bf59b))
* remove duplicate index creation from indexer events migration ([#245](https://github.com/verana-labs/verana-indexer/issues/245)) ([65c70be](https://github.com/verana-labs/verana-indexer/commit/65c70be47825e35380242de2b8384afceb89d694))
* replace the trust evaluation ttl by expiresAtTime ([#371](https://github.com/verana-labs/verana-indexer/issues/371)) ([f7f1580](https://github.com/verana-labs/verana-indexer/commit/f7f1580b811a5cacd13b64b759e3f3c3e6eb5248))
* resolve problem on DID's validation ([#246](https://github.com/verana-labs/verana-indexer/issues/246)) ([e9a8952](https://github.com/verana-labs/verana-indexer/commit/e9a895200b6c76b9d0945af8a9c070d0c48ec340))
* restructure DID document dereferencing ([#368](https://github.com/verana-labs/verana-indexer/issues/368)) ([55b2269](https://github.com/verana-labs/verana-indexer/commit/55b2269add9b80d1f5d67a462930da8bb4f98267))
* return null when no next indexer change exists ([#244](https://github.com/verana-labs/verana-indexer/issues/244)) ([881e326](https://github.com/verana-labs/verana-indexer/commit/881e326c3ef1b53057b747eb8c79ca326e15ae0f))
* **sort:** restrict list and history sorting to id only ([#339](https://github.com/verana-labs/verana-indexer/issues/339)) ([a08d4e5](https://github.com/verana-labs/verana-indexer/commit/a08d4e52a67cbc66f5c97e798adfb03cebb6f492))
* **stats:** align get, stats and count-participants with v4 ([#338](https://github.com/verana-labs/verana-indexer/issues/338)) ([d73992e](https://github.com/verana-labs/verana-indexer/commit/d73992e5475bb2497aad8a5c6d074821e47aaf12))
* stop overwriting ledger op_state and derive ACTIVE without effective_from ([#406](https://github.com/verana-labs/verana-indexer/issues/406)) ([acf7aca](https://github.com/verana-labs/verana-indexer/commit/acf7aca0eca3ac01ba0cb93b9fcc566140829a0f))
* structure field returned ([#361](https://github.com/verana-labs/verana-indexer/issues/361)) ([b767264](https://github.com/verana-labs/verana-indexer/commit/b767264fc4b15c4987ed2058a705c2cc001f10f7))
* update dev packages ([#362](https://github.com/verana-labs/verana-indexer/issues/362)) ([2f02869](https://github.com/verana-labs/verana-indexer/commit/2f028691abfed2f91ed8621df0f31764e6853e4a))
* update endpoint according to IDX-INDEXER-QRY-5 ([#289](https://github.com/verana-labs/verana-indexer/issues/289)) ([e2d2492](https://github.com/verana-labs/verana-indexer/commit/e2d24922010b91b6a47cbf09833df73c55da8196))
* update verre version ([#414](https://github.com/verana-labs/verana-indexer/issues/414)) ([7c55511](https://github.com/verana-labs/verana-indexer/commit/7c555110b6b6415244f0ac0a7179b322cfe0696f))
* upgrade verana types ([#314](https://github.com/verana-labs/verana-indexer/issues/314)) ([3fc33a3](https://github.com/verana-labs/verana-indexer/commit/3fc33a370fb1e19fd6e7663f51ca07257df81f64))
* upgrade verre to 0.4.1 dev version ([#413](https://github.com/verana-labs/verana-indexer/issues/413)) ([3a3cecd](https://github.com/verana-labs/verana-indexer/commit/3a3cecd9d69defe411dca41a5ee16e99309e0ff9))
* use gRPC instead of blockchain api ([#284](https://github.com/verana-labs/verana-indexer/issues/284)) ([b5c0416](https://github.com/verana-labs/verana-indexer/commit/b5c0416612e50eaa9ec0d8fcd955985c3332d839))
* verana-types import path (.js.js) causing startup failure ([#236](https://github.com/verana-labs/verana-indexer/issues/236)) ([c1cee21](https://github.com/verana-labs/verana-indexer/commit/c1cee21f2b34566bd29da396c78b3a19bf9a5952))

## [1.3.1](https://github.com/verana-labs/verana-indexer/compare/v1.3.0...v1.3.1) (2026-04-28)


### Bug Fixes

* prevent reentrancy in resolver poll service ([0c0ee68](https://github.com/verana-labs/verana-indexer/commit/0c0ee6869b570964a145b0bef10817e8c97f7e9b))

## [1.3.0](https://github.com/verana-labs/verana-indexer/compare/v1.2.1...v1.3.0) (2026-04-27)


### Features

* implement active participants state model with scheduled flips and counters ([#211](https://github.com/verana-labs/verana-indexer/issues/211)) ([484b1cb](https://github.com/verana-labs/verana-indexer/commit/484b1cb52651d5ab22dcdf0e68c83c450211f466))
* implement DID-based event system for WebSocket and VS Agent integration ([#223](https://github.com/verana-labs/verana-indexer/issues/223)) ([4b4cabb](https://github.com/verana-labs/verana-indexer/commit/4b4cabbe1b8acbfcbf1f946cd8a4d9c3f0b0419d))
* merge trust resolver into indexer ([#221](https://github.com/verana-labs/verana-indexer/issues/221)) ([69e5864](https://github.com/verana-labs/verana-indexer/commit/69e5864a34c0d6699be8a92ce6d46e08e16fa775))
* pause crawling on database timeout and pool exhaustion ([#213](https://github.com/verana-labs/verana-indexer/issues/213)) ([ed3ce1d](https://github.com/verana-labs/verana-indexer/commit/ed3ce1d1b82fab34ecc58d946bb039ef86937563))
* update pending tasks vp_state filtering conditions ([#209](https://github.com/verana-labs/verana-indexer/issues/209)) ([1f5e41e](https://github.com/verana-labs/verana-indexer/commit/1f5e41ed4ad99b9fdbd87512e71e25098dc94155))


### Bug Fixes

* add some guards in reindex startup to prevent unrecoverable errors ([#208](https://github.com/verana-labs/verana-indexer/issues/208)) ([c338d08](https://github.com/verana-labs/verana-indexer/commit/c338d0869e22caec935650a804cb0fce2bd71428))
* correct weight aggregation for total trust deposits ([#215](https://github.com/verana-labs/verana-indexer/issues/215)) ([b3133c4](https://github.com/verana-labs/verana-indexer/commit/b3133c4767b7b1e6144bc7b887eaede15df93939))
* start mode detection consuming lot of time ([7d923da](https://github.com/verana-labs/verana-indexer/commit/7d923dabbe8805789f6e7780ad28e57d23686453))

## [1.2.1](https://github.com/verana-labs/verana-indexer/compare/v1.2.0...v1.2.1) (2026-03-25)


### Bug Fixes

* add transaction message table as critical ([#202](https://github.com/verana-labs/verana-indexer/issues/202)) ([5e217ce](https://github.com/verana-labs/verana-indexer/commit/5e217ce683e4f9f9e1ab45de4d71410bce1d794a))
* archived-trust-registry-sync-versions ([#205](https://github.com/verana-labs/verana-indexer/issues/205)) ([d4d8906](https://github.com/verana-labs/verana-indexer/commit/d4d8906136236e50a4fa2c61262ccc3b088374cd))
* remove temporary backfill ([#206](https://github.com/verana-labs/verana-indexer/issues/206)) ([2b9e1e2](https://github.com/verana-labs/verana-indexer/commit/2b9e1e2f6837a4295ec44a3216e2dd706939ac32))

## [1.2.0](https://github.com/verana-labs/verana-indexer/compare/v1.1.0...v1.2.0) (2026-03-19)


### Features

* add granular participant attributes, filters and sorting ([#190](https://github.com/verana-labs/verana-indexer/issues/190)) ([fc7ff3f](https://github.com/verana-labs/verana-indexer/commit/fc7ff3fa8d3bf00d9c3ffba353ae2e8696005269))
* add height-sync reconciliation for trust deposit module ([#196](https://github.com/verana-labs/verana-indexer/issues/196)) ([2140049](https://github.com/verana-labs/verana-indexer/commit/21400493acc4dcc921388fd09e47bf3a50a8d857))
* add reindex job for k8s deployment ([#198](https://github.com/verana-labs/verana-indexer/issues/198)) ([f5d1309](https://github.com/verana-labs/verana-indexer/commit/f5d1309a74f5616edd7c0e8964a6f2727bee4e2a))
* permission message processing using height-based ledger sync ([#192](https://github.com/verana-labs/verana-indexer/issues/192)) ([0ea57bd](https://github.com/verana-labs/verana-indexer/commit/0ea57bdf4a1718ffa3674288fe2ae7b4eec91bda))
* trust registry message processing using height-sync strategy ([#194](https://github.com/verana-labs/verana-indexer/issues/194)) ([aa78587](https://github.com/verana-labs/verana-indexer/commit/aa785872bed79801f6ac26c1b48e73fc973acdb2))


### Bug Fixes

* include use secret to db ([#195](https://github.com/verana-labs/verana-indexer/issues/195)) ([8c36d3a](https://github.com/verana-labs/verana-indexer/commit/8c36d3a370f5cd7b1ec93e21e019c9050c887875))
* resolve trust registry sync issue and normalize permissions fields to null ([#201](https://github.com/verana-labs/verana-indexer/issues/201)) ([da53a8e](https://github.com/verana-labs/verana-indexer/commit/da53a8ec4a05e98ea6f018799ed663c099b280f7))
* several improvements in logging/queries/reindex mode tweaks ([#197](https://github.com/verana-labs/verana-indexer/issues/197)) ([00a3ce7](https://github.com/verana-labs/verana-indexer/commit/00a3ce7dfbb9915f2e231725ff3faf4df656f30b))

## [1.1.0](https://github.com/verana-labs/verana-indexer/compare/v1.0.0...v1.1.0) (2026-03-04)


### Features

* add next_change_at attribute to changes endpoint ([#189](https://github.com/verana-labs/verana-indexer/issues/189)) ([28b2962](https://github.com/verana-labs/verana-indexer/commit/28b296255ecbec7edc4f05b296f0efcaef868c2c))
* optimize crawl speed for fresh and reindex modes with memory-safe tuning ([#180](https://github.com/verana-labs/verana-indexer/issues/180)) ([4d242cb](https://github.com/verana-labs/verana-indexer/commit/4d242cb42bea5c25e98cc93e945b9f4718147b24))


### Bug Fixes

* archive inconsistency in MsgArchiveCredentialSchema ([#178](https://github.com/verana-labs/verana-indexer/issues/178)) ([7d6b1ff](https://github.com/verana-labs/verana-indexer/commit/7d6b1ff8617b0e315473d0df0b00d0f43fa2ff0b))
* optimize all APIs with proper indexing and query alignment ([#188](https://github.com/verana-labs/verana-indexer/issues/188)) ([3e766c2](https://github.com/verana-labs/verana-indexer/commit/3e766c2ba23fb85b8c6707ec5312057ca7f4ce0b))
* reduce latency in perm list endpoint ([#183](https://github.com/verana-labs/verana-indexer/issues/183)) ([d628f5f](https://github.com/verana-labs/verana-indexer/commit/d628f5ff2e44d816acdc8cbe56884ec672409161))
* refactor credential schema ([#182](https://github.com/verana-labs/verana-indexer/issues/182)) ([27436eb](https://github.com/verana-labs/verana-indexer/commit/27436ebf2529f7eae25dedddf22d1624ae72986e))

## [1.0.0](https://github.com/verana-labs/verana-indexer/compare/v1.0.0...v1.0.0) (2026-02-19)


### Features

* account reputation ([#52](https://github.com/verana-labs/verana-indexer/issues/52)) ([85dd8c9](https://github.com/verana-labs/verana-indexer/commit/85dd8c929f05bd794e5f08d2709604d43f929957))
* add indexer version ([#83](https://github.com/verana-labs/verana-indexer/issues/83)) ([15578fd](https://github.com/verana-labs/verana-indexer/commit/15578fd5cc54995c7052ee4a2512f1c66e1f5373))
* add new attributes to trust registry and credential schema ([#108](https://github.com/verana-labs/verana-indexer/issues/108)) ([bdd732f](https://github.com/verana-labs/verana-indexer/commit/bdd732ff7aa7565d763079c788bbd4d7a987b8b2))
* add new permission attributes ([#105](https://github.com/verana-labs/verana-indexer/issues/105)) ([63b9b5a](https://github.com/verana-labs/verana-indexer/commit/63b9b5a6c75d9cd8a93e24dd4cc690f3e32ab807))
* add participant filter for TR and CS ([#161](https://github.com/verana-labs/verana-indexer/issues/161)) ([ec84944](https://github.com/verana-labs/verana-indexer/commit/ec84944edd3230f9e5bd0837d40d6e408259e5ea))
* add perm query params ([#78](https://github.com/verana-labs/verana-indexer/issues/78)) ([abef17e](https://github.com/verana-labs/verana-indexer/commit/abef17efc2238281606bd82d5af30bc0ee80dad6))
* add permission attributes ([#70](https://github.com/verana-labs/verana-indexer/issues/70)) ([84ecbd8](https://github.com/verana-labs/verana-indexer/commit/84ecbd8a71ec0011afc36ad68ef2966d1ccb7894))
* add statistics persistence with HOUR, DAY, and MONTH granularities ([#107](https://github.com/verana-labs/verana-indexer/issues/107)) ([45846b0](https://github.com/verana-labs/verana-indexer/commit/45846b0a5c53699ebc7bdd6d00c039f73a96c11f))
* add swagger ui ([#43](https://github.com/verana-labs/verana-indexer/issues/43)) ([46a3189](https://github.com/verana-labs/verana-indexer/commit/46a3189cf4eaab0a3932f8712282cd31fc3d0e8f))
* add update params support ([#86](https://github.com/verana-labs/verana-indexer/issues/86)) ([7903c7c](https://github.com/verana-labs/verana-indexer/commit/7903c7c2ae3f129eb001e02826e4983b3fc67e50))
* added unknown messages guard ([#87](https://github.com/verana-labs/verana-indexer/issues/87)) ([b106036](https://github.com/verana-labs/verana-indexer/commit/b1060369d3f327e7a2216fb8e50fa94383df78b5))
* At-Block-Height header ([#66](https://github.com/verana-labs/verana-indexer/issues/66)) ([d3eb795](https://github.com/verana-labs/verana-indexer/commit/d3eb795f0c1e3e2f7972c9f8858d56ca3086c2ec))
* basic module for DID directory ([#6](https://github.com/verana-labs/verana-indexer/issues/6)) ([4a1bd33](https://github.com/verana-labs/verana-indexer/commit/4a1bd33ccb3251b73efc3056ee2342d4eec04b3b))
* events endpoint with 'block-processed' event ([#71](https://github.com/verana-labs/verana-indexer/issues/71)) ([22e88a9](https://github.com/verana-labs/verana-indexer/commit/22e88a91cc1ce75e930a91112b96318977cb5ce0))
* get trust deposit ([#47](https://github.com/verana-labs/verana-indexer/issues/47)) ([d56021e](https://github.com/verana-labs/verana-indexer/commit/d56021e4c2d044743ddc1a22965afe8bbaa3b190))
* implement perm pending tasks, cs metadata, and global metrics ([#157](https://github.com/verana-labs/verana-indexer/issues/157)) ([dca8905](https://github.com/verana-labs/verana-indexer/commit/dca8905dd6fa79e4f06ef6d617ed87f27581ae0e))
* import from aura-nw/horoscope-v2 commit f8e3b10ecc5bf905a44ad7d946bb5706827e429d ([#4](https://github.com/verana-labs/verana-indexer/issues/4)) ([7b7a684](https://github.com/verana-labs/verana-indexer/commit/7b7a684666087b1f48a5094d483339234989ab1f))
* indexer response metadata ([#32](https://github.com/verana-labs/verana-indexer/issues/32)) ([e808e85](https://github.com/verana-labs/verana-indexer/commit/e808e85b48630a93ac41a7832e23d582b3b9c737))
* initial credential schema service ([#31](https://github.com/verana-labs/verana-indexer/issues/31)) ([43f8182](https://github.com/verana-labs/verana-indexer/commit/43f81825a70a5c54ac7835022a22ca66d68fe9a1))
* initial dids module ([#28](https://github.com/verana-labs/verana-indexer/issues/28)) ([0c8d170](https://github.com/verana-labs/verana-indexer/commit/0c8d17078dbab879e1b1836558c3d83c2b531e96))
* initial trust registry crawler service ([#30](https://github.com/verana-labs/verana-indexer/issues/30)) ([dd40264](https://github.com/verana-labs/verana-indexer/commit/dd402648e26f70f6df6b1179b479a7eaaa33afca))
* reindexing ([#79](https://github.com/verana-labs/verana-indexer/issues/79)) ([451e51d](https://github.com/verana-labs/verana-indexer/commit/451e51d4fb20a02120aed6a3c63996edcbb45560))
* remove unused services ([#7](https://github.com/verana-labs/verana-indexer/issues/7)) ([8f6eb0e](https://github.com/verana-labs/verana-indexer/commit/8f6eb0e8d2d562b15f778c5f37cb127bd0bc8e45))
* return results with pagination and ordered by timestamp ([#101](https://github.com/verana-labs/verana-indexer/issues/101)) ([4d64951](https://github.com/verana-labs/verana-indexer/commit/4d6495143a9f5b941a2ae966c2300075c6067d0a))
* trust resolver api ([#59](https://github.com/verana-labs/verana-indexer/issues/59)) ([9d00fdf](https://github.com/verana-labs/verana-indexer/commit/9d00fdf87a1db8b78d4b97f36c018f0bb941cedd))
* upgrade codebase to node 22 ([#5](https://github.com/verana-labs/verana-indexer/issues/5)) ([2a2a34b](https://github.com/verana-labs/verana-indexer/commit/2a2a34ba079c4ad049cc8d53c2d62b3af9da50fa))
* use verana types npm ([#76](https://github.com/verana-labs/verana-indexer/issues/76)) ([f009788](https://github.com/verana-labs/verana-indexer/commit/f009788ba4505076779d830d5f91eadcb9fee5a7))


### Bug Fixes

* add custom storage chart ([#166](https://github.com/verana-labs/verana-indexer/issues/166)) ([1cd1ab9](https://github.com/verana-labs/verana-indexer/commit/1cd1ab90234e0df34134a7d195fdd9efa8accd13))
* add helm registry ([#114](https://github.com/verana-labs/verana-indexer/issues/114)) ([66c423a](https://github.com/verana-labs/verana-indexer/commit/66c423ac85959ef9584d78e528fd5351b764ede4))
* add memory limits ([#109](https://github.com/verana-labs/verana-indexer/issues/109)) ([2d1ac24](https://github.com/verana-labs/verana-indexer/commit/2d1ac24ac7413f651ce5550cdc7ef04d63c80804))
* api path ([#62](https://github.com/verana-labs/verana-indexer/issues/62)) ([bd27d4f](https://github.com/verana-labs/verana-indexer/commit/bd27d4faa0dfd5ac8cf5a2fc7c687100cf46e629))
* api responses ([#42](https://github.com/verana-labs/verana-indexer/issues/42)) ([795ac51](https://github.com/verana-labs/verana-indexer/commit/795ac5147ab050e3a827e62730b0863b404a8eef))
* block crawl optimization ([#74](https://github.com/verana-labs/verana-indexer/issues/74)) ([230cd84](https://github.com/verana-labs/verana-indexer/commit/230cd849cbaceb47d0ec59e3a67e9c3b0eb49177))
* block height based on latest processed block (with or without tx) ([#173](https://github.com/verana-labs/verana-indexer/issues/173)) ([3885eca](https://github.com/verana-labs/verana-indexer/commit/3885eca4dde812a09964544673810c20d73faa87))
* broken ci fixed ([#58](https://github.com/verana-labs/verana-indexer/issues/58)) ([8d4b8a5](https://github.com/verana-labs/verana-indexer/commit/8d4b8a55f49f476b89134758c033c182f9ec78e8))
* build error after ReindexCheckpoint type update ([#117](https://github.com/verana-labs/verana-indexer/issues/117)) ([f90f25a](https://github.com/verana-labs/verana-indexer/commit/f90f25ab67f46a3eea318de6ddb9514299a1301b))
* chart version ([cd4c2b6](https://github.com/verana-labs/verana-indexer/commit/cd4c2b6d9c0299255798fa6386dbe16390333466))
* cs endpoint protobuf update ([#73](https://github.com/verana-labs/verana-indexer/issues/73)) ([1cac789](https://github.com/verana-labs/verana-indexer/commit/1cac78953c33cf0c2dc03bd8e1cda17b0a385308))
* current host by default in swagger API ([7da2c15](https://github.com/verana-labs/verana-indexer/commit/7da2c15a48c3bf1bfe7185de2c54d0a46968c5c7))
* deploy dev to k8s ([2306856](https://github.com/verana-labs/verana-indexer/commit/230685669e003d043e5bbe3d5404ee74aaab1010))
* docker deployment (use js + include api docs) ([491d901](https://github.com/verana-labs/verana-indexer/commit/491d901f2874096beddb0c3fbc698e8b70e4e354))
* docker file path ([5776c68](https://github.com/verana-labs/verana-indexer/commit/5776c68935479ba468f89759b8b1bcc433906049))
* docker improvements and repo structure updated ([#56](https://github.com/verana-labs/verana-indexer/issues/56)) ([ceedc38](https://github.com/verana-labs/verana-indexer/commit/ceedc3815c404075b1feda1bbc16f193b8e52a05))
* extraEnv management in Helm chart ([303793d](https://github.com/verana-labs/verana-indexer/commit/303793d6fd69df4e56646c5fe0353a2c9a8ab32c))
* imports from verana-types ([#81](https://github.com/verana-labs/verana-indexer/issues/81)) ([d4f192a](https://github.com/verana-labs/verana-indexer/commit/d4f192a7fe7d51ab0b5a9c8092cfa2a6ea332591))
* improve API consistency across CS, TR, Permission and add account validation ([#174](https://github.com/verana-labs/verana-indexer/issues/174)) ([11d916d](https://github.com/verana-labs/verana-indexer/commit/11d916daed2c0dc56320dab6dd8b8ea98a2c0bc7))
* improve error handling and database pool stability ([#89](https://github.com/verana-labs/verana-indexer/issues/89)) ([11c5c05](https://github.com/verana-labs/verana-indexer/commit/11c5c057541f6a4f8ecbab31c75e929e8d70298b))
* incorrect document ID fixed and documentation updated ([#156](https://github.com/verana-labs/verana-indexer/issues/156)) ([ebb3632](https://github.com/verana-labs/verana-indexer/commit/ebb3632cbb002bbe35e0ccd5fb2c2e2244a90a36))
* increase default CPU and memory limits in deployment ([#120](https://github.com/verana-labs/verana-indexer/issues/120)) ([4eec857](https://github.com/verana-labs/verana-indexer/commit/4eec85708defd0dbaf71a310d3e42defbf51d2ac))
* indexer integrity, permissions, and JSON API errors ([#118](https://github.com/verana-labs/verana-indexer/issues/118)) ([3c0551e](https://github.com/verana-labs/verana-indexer/commit/3c0551e9445c597242ae3a1621bcca02fa12096e))
* linter in main ([b98c090](https://github.com/verana-labs/verana-indexer/commit/b98c09045ac6e53a98deefed772ac9b8cc42fb67))
* memory leak container restarts ([#104](https://github.com/verana-labs/verana-indexer/issues/104)) ([82770fe](https://github.com/verana-labs/verana-indexer/commit/82770fe806b98429a53ea16472df6ad15577ca88))
* persist and expose new attributes across cs, tr, and perm ([#127](https://github.com/verana-labs/verana-indexer/issues/127)) ([59460b8](https://github.com/verana-labs/verana-indexer/commit/59460b8ea99591c5c80a9f6bb0ce115e2690df6e))
* remove conflicting kubectl cmd in CI ([c303326](https://github.com/verana-labs/verana-indexer/commit/c303326a597a5de146b32bd69f29233743c5d898))
* remove swagger default filters and init genesis file/service params ([#46](https://github.com/verana-labs/verana-indexer/issues/46)) ([6a4dca5](https://github.com/verana-labs/verana-indexer/commit/6a4dca5fcfac4655be3ac25f04f5944f2c3f761c))
* removed the hasura ([#33](https://github.com/verana-labs/verana-indexer/issues/33)) ([675df38](https://github.com/verana-labs/verana-indexer/commit/675df386ffdd20540ebcbab60dc0c0e9a719a921))
* resolve history mutation and is_active issues ([#100](https://github.com/verana-labs/verana-indexer/issues/100)) ([1886368](https://github.com/verana-labs/verana-indexer/commit/1886368acd3dd3ac662f6be28557127298e711c2))
* revert getLatestBlockHeight changes ([#177](https://github.com/verana-labs/verana-indexer/issues/177)) ([a43bdbf](https://github.com/verana-labs/verana-indexer/commit/a43bdbfa7673ce5324244a7ef39a73421db0111b))
* semantic release output variables in ci ([ea670c0](https://github.com/verana-labs/verana-indexer/commit/ea670c06c77e743268b8817dcf8f7e5eda4b0d80))
* standardize blockchain numeric fields across TR, CS, DID, PERM,TD modules ([#164](https://github.com/verana-labs/verana-indexer/issues/164)) ([3cd2b4f](https://github.com/verana-labs/verana-indexer/commit/3cd2b4f1c6c7475e8e14a8c28f2f16a62d25e0cd))
* swagger vocabulary updated and permissions type fixed ([#51](https://github.com/verana-labs/verana-indexer/issues/51)) ([9c46cfa](https://github.com/verana-labs/verana-indexer/commit/9c46cfaf0ba861d2151d84c5d6eed854bd7f1f82))
* typing class storage ([#167](https://github.com/verana-labs/verana-indexer/issues/167)) ([938a9a5](https://github.com/verana-labs/verana-indexer/commit/938a9a562dd9257fb7816f646f0889942b82f90f))
* update permissions in dockerfile ([b540e69](https://github.com/verana-labs/verana-indexer/commit/b540e693e12688deeb532c23603ef08774b2a445))
* use configurable Docker image tag in Helm chart ([#121](https://github.com/verana-labs/verana-indexer/issues/121)) ([d6a6536](https://github.com/verana-labs/verana-indexer/commit/d6a6536d2a5d9a48d6ebeff189fef68a11761550))


### Miscellaneous Chores

* release 1.0.0 ([36e30e8](https://github.com/verana-labs/verana-indexer/commit/36e30e87b48787ea8edce5f51e20cdea0d3a6ca1))
