# Changelog

## [0.12.0] - 2026-12-27


### Bug fixes
- keep the decode error when a count error has no header line ([`752418e`](https://github.com/com-vitthalmirji/toon4s/commit/752418eed99a09e9bff8336b237f48a82c00f6b1)) by @vim89



### Features
- add Toon.checkRows to find missing rows (#257) ([`440e2ff`](https://github.com/com-vitthalmirji/toon4s/commit/440e2ff3543f5095b95cdb3e1d2f79f1f7a8eef7)) by @Ayush21-AI


## [0.11.12] - 2026-12-27


### Continuous Integration
- bump scala-cli-setup, the pinned version fails to install ([`18d490b`](https://github.com/com-vitthalmirji/toon4s/commit/18d490bfd37b656eb46c320f772b6f7f6af30fcc)) by @vim89


## [0.11.11] - 2026-12-27


### Bug fixes
- limit the nesting depth in encode and in the JSON parser (#174) ([`59280b5`](https://github.com/com-vitthalmirji/toon4s/commit/59280b5f85389755f526fbf6b876b01fd13ffad6)) by @Ayush21-AI
- keep the EncodeOptions constructor and copy that 0.11.1 published ([`7aaedf5`](https://github.com/com-vitthalmirji/toon4s/commit/7aaedf5f6bfe55d3f7879b7aeee9b6707faee0fe)) by @vim89


## [0.11.10] - 2026-12-27


### Bug fixes
- skip comment lines and quote strings that start with # (#150) ([`c0535d4`](https://github.com/com-vitthalmirji/toon4s/commit/c0535d41f987cc5d32ef8232e78fc5bff430727f)) by @Ayush21-AI


## [0.11.9] - 2026-12-27


### Spark
- make the document of a decode error optional ([`288d0c2`](https://github.com/com-vitthalmirji/toon4s/commit/288d0c262fbcc3040deff81a713ed5fa1f7d420b)) by @Ayush21-AI


## [0.11.8] - 2026-12-27


### Bug fixes
- move only the files of committed task attempts (#205) ([`35b6a7a`](https://github.com/com-vitthalmirji/toon4s/commit/35b6a7a037ce97ac0a8f056e231b57fb454d8941)) by @Ayush21-AI
- publish regular files only (#205) ([`6c6b86f`](https://github.com/com-vitthalmirji/toon4s/commit/6c6b86f15f308067d73bd31c6724a882f09be604)) by @Ayush21-AI
- keep the files of earlier applications on append (#227) ([`107088e`](https://github.com/com-vitthalmirji/toon4s/commit/107088e0bee059eb870a7d1cff9e4f50e38d4c0c)) by @Ayush21-AI



### Documentation
- a failed rename can leave part of a write in the output (#161) ([`db4a3ff`](https://github.com/com-vitthalmirji/toon4s/commit/db4a3ffa556aa7ad45a04e4ecef5242405434314)) by @Ayush21-AI


## [0.11.7] - 2026-12-27


### Bug fixes
- limit the depth of dotted keys and expand each value once (#198) ([`7324a46`](https://github.com/com-vitthalmirji/toon4s/commit/7324a466725e1689f10b95aad39ad8e48842524b)) by @Ayush21-AI


## [0.11.6] - 2026-12-27


### Chores
- deprecate ImmutableDecoders (#216) ([`a37b3a7`](https://github.com/com-vitthalmirji/toon4s/commit/a37b3a709d274e93248596c819b4fae22378da8a)) by @Ayush21-AI


## [0.11.5] - 2026-12-26


### Bug fixes
- apply the TOON 4.4 token and Unicode rules (#152) ([`9bee5f9`](https://github.com/com-vitthalmirji/toon4s/commit/9bee5f9a701400e1d3a0d59582c7cd6bfcc112c6)) by @Ayush21-AI



### Documentation
- update CHANGELOG.md for main [skip ci] ([`54176a5`](https://github.com/com-vitthalmirji/toon4s/commit/54176a5f1312058a461b698355dd354e80396ba1)) by @github-actions[bot]
- update CHANGELOG.md for main [skip ci] ([`df3fac9`](https://github.com/com-vitthalmirji/toon4s/commit/df3fac9fa31fde52da20c7a80aeb732c4d8d6911)) by @github-actions[bot]


## [0.11.4] - 2026-12-25


### Continuous Integration
- compare only the pin that tracks upstream ([`46a22ca`](https://github.com/com-vitthalmirji/toon4s/commit/46a22ca619ae742b68fb7c8e2d98dde0ef9452c9)) by @vim89


## [0.11.3] - 2026-12-25


### Continuous Integration
- report when the pinned spec commit falls behind upstream ([`458b6c6`](https://github.com/com-vitthalmirji/toon4s/commit/458b6c68a5ff26a55935973aa326430005ff4e1e)) by @vim89


## [0.11.2] - 2026-12-25


### Documentation
- update CHANGELOG.md for main [skip ci] ([`b27b4c5`](https://github.com/com-vitthalmirji/toon4s/commit/b27b4c54d94ac37bc7a46afc878381bb04ef4a46)) by @github-actions[bot]
- update CHANGELOG.md for main [skip ci] ([`f226bd2`](https://github.com/com-vitthalmirji/toon4s/commit/f226bd223779cb64ff66ffb2b71bb3d42c94a5c1)) by @github-actions[bot]
- cleanup ([`447bde1`](https://github.com/com-vitthalmirji/toon4s/commit/447bde199ec48f56b6b7f36fec470cd8717fcfb2)) by @vim89


## [0.11.1] - 2026-12-25


### Bug fixes
- write the same shortest digits for doubles on every JDK (#157) ([`474311a`](https://github.com/com-vitthalmirji/toon4s/commit/474311a90be81f68a509247edbd334aee7ab89c5)) by @Ayush21-AI


## [0.11.0] - 2026-12-25


### Features
- decode the good documents and report the bad ones (#177) ([`d9fa285`](https://github.com/com-vitthalmirji/toon4s/commit/d9fa2854f790a062e6fa940ff8c16e5a39027ede)) by @Ayush21-AI


## [0.10.2] - 2026-12-25


### Bug fixes
- decide the exit code in main (#158) ([`5f2ba23`](https://github.com/com-vitthalmirji/toon4s/commit/5f2ba238fef9ef1df0e0229f65e78631c5250d61)) by @Ayush21-AI


## [0.10.1] - 2026-12-25


### Continuous Integration
- stop deleting tags that have no github release ([`2267528`](https://github.com/com-vitthalmirji/toon4s/commit/2267528fe247c8b0b3a163db2ad519bf6e0fffb6)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`66a9735`](https://github.com/com-vitthalmirji/toon4s/commit/66a9735f71c8a3e6058c8ed7121c6175fe881ba8)) by @github-actions[bot]


## [0.10.0] - 2026-12-25


### Bug fixes
- validate headers, depths and counts as TOON 4.4 does (#151) ([`7aa1c9c`](https://github.com/com-vitthalmirji/toon4s/commit/7aa1c9cf6e48cb925ee879dcf67e47b7659e4c64)) by @Ayush21-AI
- write NaN and infinity as null in formatDouble (#176) ([`fcafcb3`](https://github.com/com-vitthalmirji/toon4s/commit/fcafcb3fcf4a075e85c72f4f2ba0882852c364a6)) by @Ayush21-AI
- reject JSON that breaks the number and string grammar (#162) ([`c84346f`](https://github.com/com-vitthalmirji/toon4s/commit/c84346fe2c3c580e967e830e0a7f72feebd111b2)) by @Ayush21-AI
- reject TOON documents without one clear row array (#160) ([`4dc0b30`](https://github.com/com-vitthalmirji/toon4s/commit/4dc0b3080ab41b8b0569d3640bfdc8a0ac98dc6f)) by @Ayush21-AI
- prevent raw placeholder replacement cascades ([`658c121`](https://github.com/com-vitthalmirji/toon4s/commit/658c121e1bc35c397903d22b02214befa3cd5e46)) by @anish1206
- make JavaJsonTextSpec's EncodeError match exhaustive ([`8c95c89`](https://github.com/com-vitthalmirji/toon4s/commit/8c95c896f973c9cb3e99f63bb8f003b92461d254)) by @vim89
- make macos-latest test leg non-blocking with a timeout ([`185412d`](https://github.com/com-vitthalmirji/toon4s/commit/185412dbe63fd54524ce59bc32d6134c116ece1b)) by @vim89
- move macos-latest test to its own non-gating job ([`d1be65e`](https://github.com/com-vitthalmirji/toon4s/commit/d1be65e60fa8f79f8544211f3be4a05c084d455d)) by @vim89
- remove unresolvable scaladoc links blocking publish ([`61dd5dd`](https://github.com/com-vitthalmirji/toon4s/commit/61dd5dd812191a8e44c7e24dd38507584c990268)) by @vim89
- apply path expansion in Toon.decodeFrom (#146) ([`2c48c60`](https://github.com/com-vitthalmirji/toon4s/commit/2c48c60d4a529c81a954e2686880885c041f6e03)) by @saurabh12nxf
- distinguish empty arrays from scalar and tabular [] cells (#153) ([`5631f35`](https://github.com/com-vitthalmirji/toon4s/commit/5631f35d0361f8d4eadfa8ad766b49940f889eae)) by @saurabh12nxf



### Continuous Integration
- skip advisory macOS job during workflow_call so release gate is not dragged down ([`542aa4e`](https://github.com/com-vitthalmirji/toon4s/commit/542aa4e473ac517cbc5bebb90dc6dc9b01c751c8)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`eae9c8a`](https://github.com/com-vitthalmirji/toon4s/commit/eae9c8a6470c2caaf00598b4835d41bc99ec18b9)) by @github-actions[bot]



### Features
- convert between JSON text and TOON from Java (#159) ([`4ac2eb0`](https://github.com/com-vitthalmirji/toon4s/commit/4ac2eb0b1a4c11afaf62d9624e0086de691f9f0c)) by @Ayush21-AI
- add encode-time value replacer ([`5596f65`](https://github.com/com-vitthalmirji/toon4s/commit/5596f6507214188edbf85ba8817dfc44cef0cf85)) by @anish1206
- support nested field groups in tabular arrays (#148) ([`7ca9deb`](https://github.com/com-vitthalmirji/toon4s/commit/7ca9debd3fc28cae5eb0d8a89f3303fd1c35f226)) by @saurabh12nxf



### Tests
- normalize line endings in NestedTabularGroupsSpec encoder expectations (#148) ([`7b24ad5`](https://github.com/com-vitthalmirji/toon4s/commit/7b24ad58882385bf2f1fd5cf030a56ec61e7e984)) by @saurabh12nxf



### Style
- format encode-time replacer files ([`77ab14d`](https://github.com/com-vitthalmirji/toon4s/commit/77ab14d3816c2556260ce90b70623beb0d93f22e)) by @anish1206
- format EmptyArrayAndCellParitySpec (#153) ([`63a83b9`](https://github.com/com-vitthalmirji/toon4s/commit/63a83b9d15191350b3ab96184bdeb8d70d21b731)) by @saurabh12nxf


## [0.9.6] - 2026-12-24


### Bug fixes
- reject input that is not valid UTF-8 (#154) ([`cffc5a7`](https://github.com/com-vitthalmirji/toon4s/commit/cffc5a79484c2210c0273894ddd373bcdb31537f)) by @Ayush21-AI
- encode java.sql.Date and java.sql.Time as local values (#163) ([`09ecfda`](https://github.com/com-vitthalmirji/toon4s/commit/09ecfda3fa2c2f37559bfa8fe63d104d6a2f4844)) by @Ayush21-AI
- use the exponent form when a number is shorter that way (#165) ([`ab94e55`](https://github.com/com-vitthalmirji/toon4s/commit/ab94e556a9a86386686c3960906c414e7f10b48b)) by @Ayush21-AI
- reject map keys that become the same field name (#164) ([`6c57e3b`](https://github.com/com-vitthalmirji/toon4s/commit/6c57e3b2cb4db43a3ec2d120a71ab9f8c8908827)) by @Ayush21-AI



### Documentation
- update CHANGELOG.md for main [skip ci] ([`4e9d6bc`](https://github.com/com-vitthalmirji/toon4s/commit/4e9d6bcda6dc54c9b64c67eae61cc9358a42ad02)) by @github-actions[bot]



### Performance
- do not rebuild field indices of nested structs per row (#178) ([`98f86c6`](https://github.com/com-vitthalmirji/toon4s/commit/98f86c6a4cea070788d2a4113cb68e636b92615a)) by @Ayush21-AI



### Tests
- run the TOON 4.4 conformance fixtures (#147) ([`a3eb828`](https://github.com/com-vitthalmirji/toon4s/commit/a3eb828a40b08ad01bf0efebd81e235a71b2d103)) by @Ayush21-AI
- record how pending 4.4 cases fail and compare field order (#147) ([`47d80a6`](https://github.com/com-vitthalmirji/toon4s/commit/47d80a6c3fff64c70af0168dffbd161def0034a8)) by @Ayush21-AI
- record the error type of pending 4.4 cases (#147) ([`2cf04ec`](https://github.com/com-vitthalmirji/toon4s/commit/2cf04ecfed92a84e725b1fd3a8976cdc326dbe98)) by @Ayush21-AI
- name the input when encoding fails (#165) ([`ebec9a1`](https://github.com/com-vitthalmirji/toon4s/commit/ebec9a13d8bdf8228ca396f40c30670485c6d870)) by @Ayush21-AI


## [0.9.5] - 2026-12-23


### Documentation
- update CHANGELOG.md for main [skip ci] ([`4043868`](https://github.com/com-vitthalmirji/toon4s/commit/4043868d5189afb7676751d7d0912e23a492c9ff)) by @github-actions[bot]
- explain idempotency keys for writeToLlmPartitions (#72) ([`abb86e2`](https://github.com/com-vitthalmirji/toon4s/commit/abb86e25749dc0347d3eada4d6cfc8b01df2eb16)) by @kannupriyakalra



### Tests
- cover the DataSource V2 write commit failure and abort paths (#73) ([`097aad2`](https://github.com/com-vitthalmirji/toon4s/commit/097aad2c0fbd0ce8e2cceaa59e5c14dab5f4f3e0)) by @kannupriyakalra
- format ToonDataSourceV2AbortTest ([`d7f653f`](https://github.com/com-vitthalmirji/toon4s/commit/d7f653fbd7453f4ad51fded2037b9d2b8b3af341)) by @kannupriyakalra


## [0.9.4] - 2026-11-04


### Build System
- add Scala Steward configuration (#113) ([`d29eac6`](https://github.com/com-vitthalmirji/toon4s/commit/d29eac6b81f05e752edf76230ba86e021a7c860d)) by @kannupriyakalra



### Documentation
- update CHANGELOG.md for main [skip ci] ([`dbdfb28`](https://github.com/com-vitthalmirji/toon4s/commit/dbdfb28b66bc59ca67419c29681174412fa2f055)) by @github-actions[bot]
- add a first contribution section to CONTRIBUTING (#117) ([`67aab5c`](https://github.com/com-vitthalmirji/toon4s/commit/67aab5c1530aaa0c0f5f66ae7798559876d77229)) by @kannupriyakalra
- add a runnable scala-cli quickstart example (#115) ([`78b3237`](https://github.com/com-vitthalmirji/toon4s/commit/78b32376080621055d722fdb922907f0b080ca3f)) by @kannupriyakalra



### Tests
- cover option parsing, round trips and failure paths (#105) ([`c5b3f59`](https://github.com/com-vitthalmirji/toon4s/commit/c5b3f5965e4569cb1066b5dc1214e9f12a680d73)) by @kannupriyakalra
- format MainSpec ([`67dc30f`](https://github.com/com-vitthalmirji/toon4s/commit/67dc30f059af6201f1fa2a1e9c4df8281f1e41df)) by @kannupriyakalra



### Tools
- add a parser for workload measurement logs (#71) ([`7d78642`](https://github.com/com-vitthalmirji/toon4s/commit/7d78642c4213242b7c9ff53c974ca56ef39062a5)) by @kannupriyakalra


## [0.9.3] - 2026-10-20


### Documentation
- update CHANGELOG.md for main [skip ci] ([`5402c83`](https://github.com/com-vitthalmirji/toon4s/commit/5402c83334475728ba7bad80274680c6fedafa31)) by @github-actions[bot]


## [0.9.2] - 2026-10-20


### Build System
- build with Scala 3.3.8 LTS (#111) ([`56f0f51`](https://github.com/com-vitthalmirji/toon4s/commit/56f0f513bb3c5299a4b3b9ef3f0395fa647cccaa)) by @kannupriyakalra



### Documentation
- update CHANGELOG.md for main [skip ci] ([`35d5cf4`](https://github.com/com-vitthalmirji/toon4s/commit/35d5cf4783deaadf95f2b78dc683a4d8267005ac)) by @github-actions[bot]



### Tests
- test the Scala 2.13 version the build publishes with (#109) ([`83092d3`](https://github.com/com-vitthalmirji/toon4s/commit/83092d34636a03c76da890ea9a61f79cb2bf6f5b)) by @kannupriyakalra


## [0.9.1] - 2026-06-06


### Documentation
- update CHANGELOG.md for main [skip ci] ([`887fd07`](https://github.com/com-vitthalmirji/toon4s/commit/887fd073f6d526816541a9e6d6b908f7e7345aa0)) by @github-actions[bot]


## [0.9.0] - 2026-06-06


### Bug fixes
- fix scaladoc link to private object that broke 2.13 doc (#97) ([`f69a174`](https://github.com/com-vitthalmirji/toon4s/commit/f69a174c8fea795cdc848597dcddba977c230943)) [#97](https://github.com/com-vitthalmirji/toon4s/pull/97) by @vim89



### Build System
- build object map directly when decoding (#89) ([`3dd72d5`](https://github.com/com-vitthalmirji/toon4s/commit/3dd72d5457d28466ff1a207b3dbdfb54cfea7a52)) [#89](https://github.com/com-vitthalmirji/toon4s/pull/89) by @vim89
- build tabular row map directly when decoding (#90) ([`f9a9027`](https://github.com/com-vitthalmirji/toon4s/commit/f9a9027b59f54dcd385f1afc11fd0ece6bfcea94)) [#90](https://github.com/com-vitthalmirji/toon4s/pull/90) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`5fe5ed9`](https://github.com/com-vitthalmirji/toon4s/commit/5fe5ed9f9ed57d1db6fae297c2477be3826538d9)) by @github-actions[bot]



### Features
- spark-bench-harness + spark-numeric-fidelity + core-raw-primitives + spark-direct-emitter + spark-remove-legacy-llmclient + spark-aiquery-example ([`03420e0`](https://github.com/com-vitthalmirji/toon4s/commit/03420e0023583d84b01759856e728b1a618434fa)) [#83](https://github.com/com-vitthalmirji/toon4s/pull/83) by @vim89


## [0.8.2] - 2026-06-02


### Documentation
- update CHANGELOG.md for main [skip ci] ([`5bccd03`](https://github.com/com-vitthalmirji/toon4s/commit/5bccd037ecf9477589876e1ba2051e9dc08aeedc)) by @github-actions[bot]


## [0.8.1] - 2026-02-22


### Bug fixes
- fix UDF correctness, remove duplicate conf helper, optimize array ([`1deb36f`](https://github.com/com-vitthalmirji/toon4s/commit/1deb36f477bcbf440fea4573f94d1fc8a166d81f)) by @vim89
- fix Normalize.toJson to pass through JsonValue types ([`f0ff5b1`](https://github.com/com-vitthalmirji/toon4s/commit/f0ff5b1722ad244a701453aee3354396a1d57381)) by @vim89
- spark encoding performance bottlenecks ([`297f9da`](https://github.com/com-vitthalmirji/toon4s/commit/297f9da0e77c34a498f95d1fc50dca049eabbdb5)) [#68](https://github.com/com-vitthalmirji/toon4s/pull/68) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`28e777d`](https://github.com/com-vitthalmirji/toon4s/commit/28e777dca76f90e984e591ba5b9e6f3b735cd0d0)) by @github-actions[bot]


## [0.8.0] - 2026-02-21


### Bug fixes
- fix spark integration blockers and cleanup ([`f4f38c2`](https://github.com/com-vitthalmirji/toon4s/commit/f4f38c2c2df3dad706947d944f9f727e9183a4aa)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`0830dfc`](https://github.com/com-vitthalmirji/toon4s/commit/0830dfc6e4f7e65a84a4d3801e42820516dd3959)) by @github-actions[bot]
- cleanup ([`79dee62`](https://github.com/com-vitthalmirji/toon4s/commit/79dee627f8924b627d8047397b0b90e9642a6f5e)) by @vim89
- updated MAINTAINERS.md ([`903dda8`](https://github.com/com-vitthalmirji/toon4s/commit/903dda8858dcf4a44ff2211f7492b7edfd9dee02)) by @vim89
- cleanup ([`bd59d55`](https://github.com/com-vitthalmirji/toon4s/commit/bd59d553d86cf1f1da4e2f036df1f2dc3963a586)) by @vim89



### Features
- harden spark integration and readiness pack ([`e2a6b0d`](https://github.com/com-vitthalmirji/toon4s/commit/e2a6b0df02676edabdb2733da8122da52ff7af1b)) [#63](https://github.com/com-vitthalmirji/toon4s/pull/63) by @vim89



### Spark
- add stable ToonSparkOptions API ([`b01a037`](https://github.com/com-vitthalmirji/toon4s/commit/b01a037a10ea95cc1f3ad5fe5586b5ce2d54fd4c)) by @vim89
- add datasource and sql extension ([`469edc5`](https://github.com/com-vitthalmirji/toon4s/commit/469edc5502550fcc954d5264e53fd89cc6076560)) by @vim89
- format datasource and extension files ([`62124fc`](https://github.com/com-vitthalmirji/toon4s/commit/62124fc7301792e1a3aae1db4c7f989aae51ff0f)) by @vim89
- harden adoption guardrails ([`eb0d949`](https://github.com/com-vitthalmirji/toon4s/commit/eb0d949268719bfdae5f17a4329685d84b672f9e)) by @vim89
- remove parser extension risk ([`4e0ccd1`](https://github.com/com-vitthalmirji/toon4s/commit/4e0ccd122a76f769494c1009fec8db6d3fc9764f)) by @vim89
- align extension and datasource safety ([`5ad383f`](https://github.com/com-vitthalmirji/toon4s/commit/5ad383fa5a89c9be20707b4403bd34f1f8579451)) by @vim89


## [0.7.0] - 2026-02-06


### Bug fixes
- remove unused collect helper ([`cd90d05`](https://github.com/com-vitthalmirji/toon4s/commit/cd90d05becab5fe4085b169e5b7c033a32345c95)) by @vim89
- keep token metrics unbiased ([`707c430`](https://github.com/com-vitthalmirji/toon4s/commit/707c43044e7bdd477817f422dcf41354546fd5cf)) by @vim89
- always unpersist cached CDC batch ([`952b6f3`](https://github.com/com-vitthalmirji/toon4s/commit/952b6f37a970859c5af421a5466394869b500714)) by @vim89
- format DeltaLake CDC tests ([`ab36e2e`](https://github.com/com-vitthalmirji/toon4s/commit/ab36e2e9d6135da2321b81001cb37b38dc2bc793)) by @vim89



### Chores
- sync with main [skip ci] ([`8132de6`](https://github.com/com-vitthalmirji/toon4s/commit/8132de6a16b0aacc53a5f68b432c018ddd6c5804)) by @github-actions[bot]



### Documentation
- update CHANGELOG.md for main [skip ci] ([`b8ffc1c`](https://github.com/com-vitthalmirji/toon4s/commit/b8ffc1c153368f036c2ae3e9ad5af55b28994000)) by @github-actions[bot]



### Features
- strengthen spark temporal interop and streaming safety ([`14e100d`](https://github.com/com-vitthalmirji/toon4s/commit/14e100d88ee0016720e683004623b91ba8cad249)) [#61](https://github.com/com-vitthalmirji/toon4s/pull/61) by @vim89


## [0.6.4] - 2026-02-06


### Chores
- sync with main [skip ci] ([`3761b0a`](https://github.com/com-vitthalmirji/toon4s/commit/3761b0ab4ed52aa115d4a574dfa9b529bb7435d1)) by @github-actions[bot]
- Spark compatibility matrix ([`51ddbf5`](https://github.com/com-vitthalmirji/toon4s/commit/51ddbf5ca205ffd556486b4beb63433543403ca0)) [#60](https://github.com/com-vitthalmirji/toon4s/pull/60) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`36f2362`](https://github.com/com-vitthalmirji/toon4s/commit/36f2362ca3127eafe8b4903324d3b1d01b74b3e4)) by @github-actions[bot]


## [0.6.3] - 2026-02-06


### Bug fixes
- spark P1 runtime cleanup ([`b2d528a`](https://github.com/com-vitthalmirji/toon4s/commit/b2d528a766bc521609203cb1c93f3f579e927261)) [#59](https://github.com/com-vitthalmirji/toon4s/pull/59) by @vim89



### Chores
- sync with main [skip ci] ([`cc275cd`](https://github.com/com-vitthalmirji/toon4s/commit/cc275cd92ebf3e7de6dfd5f49b2a4cf35a8c71a8)) by @github-actions[bot]



### Documentation
- update CHANGELOG.md for main [skip ci] ([`44a7306`](https://github.com/com-vitthalmirji/toon4s/commit/44a7306ab3f0ed0611a06e24dd2daa68c0ff599a)) by @github-actions[bot]


## [0.6.2] - 2026-02-06


### Bug fixes
- spark P0 compatibility fixes ([`46cd513`](https://github.com/com-vitthalmirji/toon4s/commit/46cd5137be4a554e5ab1def9694e032b4f18cb99)) [#58](https://github.com/com-vitthalmirji/toon4s/pull/58) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`55ab5e1`](https://github.com/com-vitthalmirji/toon4s/commit/55ab5e18cfcd984e2c1b31bebf55e2dc425675c4)) by @github-actions[bot]


## [0.6.1] - 2026-02-06


### Documentation
- update CHANGELOG.md for main [skip ci] ([`a6bb88f`](https://github.com/com-vitthalmirji/toon4s/commit/a6bb88f022cf4e44dd3f9f1cf991b868a02a7a6a)) by @github-actions[bot]


## [0.6.0] - 2026-02-06


### Bug fixes
- align decode with latest spec fixtures ([`312c154`](https://github.com/com-vitthalmirji/toon4s/commit/312c154f9a612632e68522af223946a60862ea13)) by @vim89
- align encode layout with latest fixtures ([`39805de`](https://github.com/com-vitthalmirji/toon4s/commit/39805de91a21283d463be532d74808010e532b35)) by @vim89
- align decode with latest spec fixtures ([`ee01463`](https://github.com/com-vitthalmirji/toon4s/commit/ee014632ff59d9da3d48393f5f618f0339fa86c9)) by @vim89
- align encode layout with latest fixtures ([`2245742`](https://github.com/com-vitthalmirji/toon4s/commit/2245742539a49519b56893a513303c64f5393111)) by @vim89
- align encode layout with latest fixtures ([`0113d09`](https://github.com/com-vitthalmirji/toon4s/commit/0113d09c6db326870be2c6907fad8029cfc549e4)) by @vim89



### Continuous Integration
- add spec fixture sync guard ([`d29fd28`](https://github.com/com-vitthalmirji/toon4s/commit/d29fd2800d69410a64f8e2274e72040c5b8ab448)) by @vim89
- pin spec sync ref and gate status ([`c41e11d`](https://github.com/com-vitthalmirji/toon4s/commit/c41e11d18e6854195f301f19424661998fcd1448)) by @vim89
- pin spec sync ref and gate status ([`ef0cecd`](https://github.com/com-vitthalmirji/toon4s/commit/ef0cecd45b5030d057106cfc081384276ff2922a)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`bab5cde`](https://github.com/com-vitthalmirji/toon4s/commit/bab5cde5d3d1232c9db5d33259cb68e44baeb699)) by @github-actions[bot]
- fix toon4s-spark version [skip ci] [skip release] ([`0979165`](https://github.com/com-vitthalmirji/toon4s/commit/09791659d8bffa9e81935db7bde5e736b5672228)) by @vim89
- align spec docs to v3.0.x ([`e2f25d0`](https://github.com/com-vitthalmirji/toon4s/commit/e2f25d092bac67cf903628911af60345151a2e20)) by @vim89



### Tests
- sync conformance fixtures from spec ([`ab09f91`](https://github.com/com-vitthalmirji/toon4s/commit/ab09f91d8584ca40e48675548433f5982cd425bb)) by @vim89
- fix sync conformance fixtures from spec ([`db1b6dd`](https://github.com/com-vitthalmirji/toon4s/commit/db1b6dd51df7ea50dc44a818d66619494a7e5ec0)) [#50](https://github.com/com-vitthalmirji/toon4s/pull/50) by @vim89
- add spec sync regression cases ([`d6b735a`](https://github.com/com-vitthalmirji/toon4s/commit/d6b735ad412dab5a5c207deab58b96d65ace1261)) by @vim89
- format spec sync regression spec ([`a8ae7d5`](https://github.com/com-vitthalmirji/toon4s/commit/a8ae7d55e2a5cf71873f12b82744ff5dcad76356)) by @vim89
- normalize eol in regression spec ([`cb50d80`](https://github.com/com-vitthalmirji/toon4s/commit/cb50d80a6ff32eebcb6fa78fb7388fd637d1a8c1)) by @vim89
- format spec sync regression spec ([`c53cbe0`](https://github.com/com-vitthalmirji/toon4s/commit/c53cbe068248d1a19d76ebfa53a4c20303c059df)) by @vim89
- normalize eol in regression spec ([`6e61916`](https://github.com/com-vitthalmirji/toon4s/commit/6e6191641185c163027a5f1d5225e7d3deb84d06)) by @vim89
- format spec sync regression spec ([`1c6c824`](https://github.com/com-vitthalmirji/toon4s/commit/1c6c82429b3339bdc1aa1bf031c760d3041fe6ab)) by @vim89
- normalize eol in regression spec ([`7352abb`](https://github.com/com-vitthalmirji/toon4s/commit/7352abbd1d5fb27c4fd96a1fddd79ee0caf506fe)) by @vim89
- format spec sync regression spec ([`e1c0613`](https://github.com/com-vitthalmirji/toon4s/commit/e1c061399d40d1368d56c32c0ce0d24a33737956)) by @vim89
- normalize eol in regression spec ([`b5ecbb7`](https://github.com/com-vitthalmirji/toon4s/commit/b5ecbb7c3b1ac9c13a2df641cf3e5848273d2f0c)) by @vim89


## [0.5.0] - 2025-12-11


### Bug fixes
- address PR review comments ([`41f0289`](https://github.com/com-vitthalmirji/toon4s/commit/41f0289fc5beb2ff7567aa0234552db88a7dcff2)) by @vim89
- restore SparkDatasetOpsTest with placeholder tests ([`2b5fea6`](https://github.com/com-vitthalmirji/toon4s/commit/2b5fea6e3ee52bb2d18628d809db075b2f20a1f7)) by @vim89
- escape dollar signs in scaladoc code examples ([`acbce59`](https://github.com/com-vitthalmirji/toon4s/commit/acbce596cfd78afdcc7e8eb46850501d5637f977)) by @vim89



### Chores
- apply scalafmt formatting after merge ([`abbab85`](https://github.com/com-vitthalmirji/toon4s/commit/abbab850de8689fca9afcd86c8a0b9a952421e8e)) by @vim89



### Continuous Integration
- update workflows for multi-module publishing ([`fd6ba39`](https://github.com/com-vitthalmirji/toon4s/commit/fd6ba397689d4085a233d100fe04638471f49865)) by @vim89
- update workflows for multi-module publishing ([`638f08e`](https://github.com/com-vitthalmirji/toon4s/commit/638f08ecabf46aaec025dad9aa45eec2678e8d52)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`ce3340d`](https://github.com/com-vitthalmirji/toon4s/commit/ce3340d2606191fd64e346747c033c5956351f12)) by @github-actions[bot]
- fix mermaid diagram color format ([`4c68339`](https://github.com/com-vitthalmirji/toon4s/commit/4c683395e16e2d5f325a4d719de87b00b01befcb)) by @vim89
- diagrams [skip ci] [skip release] ([`8da3895`](https://github.com/com-vitthalmirji/toon4s/commit/8da38959f46b85332d0db7469c1ced7d8affcc06)) by @vim89
- add comprehensive README for spark integration module ([`f285721`](https://github.com/com-vitthalmirji/toon4s/commit/f2857219311a1185d72589646583e047b4280a82)) by @vim89
- add architecture design section to spark README ([`9bcd293`](https://github.com/com-vitthalmirji/toon4s/commit/9bcd2939b23570ea863979362490884a762afbfb)) by @vim89
- spark-integration README update ([`6c602bc`](https://github.com/com-vitthalmirji/toon4s/commit/6c602bcf587f8de2835fa00978341b598f5db853)) by @vim89
- update spark README.md [skip ci] [skip release] ([`6e537de`](https://github.com/com-vitthalmirji/toon4s/commit/6e537de3c29aa266261d178dc06e634c2187ac09)) by @vim89



### Features
- add spark integration module with DataFrame-TOON conversion ([`2251f72`](https://github.com/com-vitthalmirji/toon4s/commit/2251f72e7830660136211dcaf787b09d956888a0)) by @vim89
- add type-safe Dataset[T] support for toon4s-spark ([`48b455d`](https://github.com/com-vitthalmirji/toon4s/commit/48b455d3a5f7463878c8d81a8b38b1bf086e5a96)) by @vim89
- apache spark integration ([`546625e`](https://github.com/com-vitthalmirji/toon4s/commit/546625ebe3794622184d12945382850f53fe65d2)) [#48](https://github.com/com-vitthalmirji/toon4s/pull/48) by @vim89



### Refactoring
- align LlmClient with llm4s conversation model and design patterns ([`bf38c43`](https://github.com/com-vitthalmirji/toon4s/commit/bf38c43df98e26f4294c51d93318802664c92f4a)) by @vim89



### Chroe
- scalafmt ([`2d39027`](https://github.com/com-vitthalmirji/toon4s/commit/2d39027f8b681209ce3a76e6ffbdc40877a59a05)) by @vim89
- cleanup ([`79c8072`](https://github.com/com-vitthalmirji/toon4s/commit/79c8072e19e6c6a182a2943681c8872c3089f171)) by @vim89
- fix unit tests ([`87c5ff9`](https://github.com/com-vitthalmirji/toon4s/commit/87c5ff9650eb4c1afac1c0942e13eb2d681e68d3)) by @vim89
- cleanup ([`ae3979a`](https://github.com/com-vitthalmirji/toon4s/commit/ae3979a663710c0864610721595aa0a69e44c687)) by @vim89
- cleanup ([`7d1b383`](https://github.com/com-vitthalmirji/toon4s/commit/7d1b3832ac6cdbb7d21a0c090d711205a4b460e3)) by @vim89
- cleanup ([`61f9992`](https://github.com/com-vitthalmirji/toon4s/commit/61f9992a71f8cb44a82349d3576e8142e3c56f59)) by @vim89
- scalafmt run automatically only on non-Windows platforms ([`459b547`](https://github.com/com-vitthalmirji/toon4s/commit/459b547ffe1eb0473d4aeb82388935d2e7954f6c)) by @vim89
- cleanup ([`b5a8d47`](https://github.com/com-vitthalmirji/toon4s/commit/b5a8d47dbbf796802173372c1f6837852d5b5d7f)) by @vim89
- Remove the old toon4s compare module ([`fb76a2d`](https://github.com/com-vitthalmirji/toon4s/commit/fb76a2d3a5430e03ea03d7a1b9a6809a11ff0ab9)) by @vim89


## [0.4.4] - 2025-12-10


### Documentation
- add co-author attribution guide and helper script ([`f8d9bf5`](https://github.com/com-vitthalmirji/toon4s/commit/f8d9bf598a08f208702b3c6d24350031e0cd288a)) by @vim89
- update CHANGELOG.md for main [skip ci] ([`b41ef19`](https://github.com/com-vitthalmirji/toon4s/commit/b41ef194d7aa336a5dca56a6795ca1392a5c0c67)) by @github-actions[bot]
- cleanup ([`9e6562c`](https://github.com/com-vitthalmirji/toon4s/commit/9e6562c5756cd7fc567a66b44e77802aa8e36a98)) by @vim89
- add architecture diagrams and update benchmarks ([`18946cc`](https://github.com/com-vitthalmirji/toon4s/commit/18946cc3c47cd7a7270166746c2856b44f27fa93)) by @vim89
- add architecture diagrams and design patterns ([`75b4675`](https://github.com/com-vitthalmirji/toon4s/commit/75b46752b8573707dd0aeb8e383e8e8c02811573)) by @vim89
- cleanup ([`df34963`](https://github.com/com-vitthalmirji/toon4s/commit/df34963a0cd13f5758dca146b03e5254cb4ffa0d)) by @vim89
- cleanup ([`44ee817`](https://github.com/com-vitthalmirji/toon4s/commit/44ee817c0431eafe18c45fef193e306168be7a21)) by @vim89
- cleanup ([`868ac32`](https://github.com/com-vitthalmirji/toon4s/commit/868ac3214841729de3dda0abe30df96a089487a2)) by @vim89


## [0.4.3] - 2025-12-09


### Documentation
- credit @rorygraves for PR #42 performance improvements ([`99f7713`](https://github.com/com-vitthalmirji/toon4s/commit/99f7713cd9c43ba74842df1f3186efb39055ce97)) by @vim89
- Fix [skip ci] [skip release] ([`31158b4`](https://github.com/com-vitthalmirji/toon4s/commit/31158b42baec6b51b454eba2dbb22c36102a1377)) by @vim89
- update CHANGELOG.md for main [skip ci] ([`e0bda3f`](https://github.com/com-vitthalmirji/toon4s/commit/e0bda3f1162d8d172950b7a56a9d91044053ed03)) by @github-actions[bot]


## [0.4.2] - 2025-12-09


### Bug fixes
- remove duplicate definitions in Primitives.scala ([`f634b4f`](https://github.com/com-vitthalmirji/toon4s/commit/f634b4f25d3f212021c4db39c40aed3965347695)) by @vim89
- cleanup ([`a184813`](https://github.com/com-vitthalmirji/toon4s/commit/a184813d3ee8d6aa538f4a82a72bf7cadbbc92eb)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`4fe9090`](https://github.com/com-vitthalmirji/toon4s/commit/4fe909054aab2bb0549eb236d26ce55596f5613f)) by @github-actions[bot]
- add performance optimization results showing 2x improvement ([`81fbca6`](https://github.com/com-vitthalmirji/toon4s/commit/81fbca65169027175337992f9a1857613185d064)) by @vim89
- update benchmarks with 2x performance improvement results ([`9a5f701`](https://github.com/com-vitthalmirji/toon4s/commit/9a5f70127b840dc41fb590a8d7f682025e11ef24)) by @vim89



### Performance
- cache common array headers ([`8c31c64`](https://github.com/com-vitthalmirji/toon4s/commit/8c31c6427d5eddd4f13ae53148bf5518ee2801ea)) by @vim89
- combine quote find and unescape ([`865742b`](https://github.com/com-vitthalmirji/toon4s/commit/865742b24c5180d40f980c6c247f5d5dc03ed97b)) by @vim89


## [0.4.1] - 2025-12-08


### Documentation
- update CHANGELOG.md for main [skip ci] ([`7551c81`](https://github.com/com-vitthalmirji/toon4s/commit/7551c81ea9ee2ce7fd3bc2f207955c51b4d7c82d)) by @github-actions[bot]



### Performance
- optimize encode performance ~2x improvement ([`f8933be`](https://github.com/com-vitthalmirji/toon4s/commit/f8933be4f1fb3213bbc8a081a0cbed2db3336582))


## [0.4.0] - 2025-12-04


### Bug fixes
- cleanup ([`5f37b2b`](https://github.com/com-vitthalmirji/toon4s/commit/5f37b2be37d83916f89dcbf5ed8f7832859c3b92)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`c1405fb`](https://github.com/com-vitthalmirji/toon4s/commit/c1405fb0c91d94365ee9f10309af3f4278ae8dc3)) by @github-actions[bot]



### Features
- Align toon4s with TOON v2.1.0 and emit v3 row-depth tabular layout. ([`555b989`](https://github.com/com-vitthalmirji/toon4s/commit/555b989709b620b6be30ac607482c6f68b49bd87)) by @vim89
- Align toon4s with TOON v2.1.0 and emit v3 row-depth tabular layout. ([`4c79d84`](https://github.com/com-vitthalmirji/toon4s/commit/4c79d84ad7469b737be1e728c1d35c9cfb2b7ba4)) by @vim89
- align toon4s with TOON v2.1.0 and v3 row-depth layout ([`248021c`](https://github.com/com-vitthalmirji/toon4s/commit/248021c53c2f1f4720f4305ce78f1f30f0ec9530)) by @vim89



### Performance
- hoist structuralChars Set and avoid trim allocation in Primitives ([`1d18cb2`](https://github.com/com-vitthalmirji/toon4s/commit/1d18cb2a31e69047a6d9031a809d237b2557a456)) by @vim89
- pre-allocate StringBuilder capacity in Encoders hot paths ([`52cce65`](https://github.com/com-vitthalmirji/toon4s/commit/52cce650421d4990467186f294541baafa72511c)) by @vim89
- add quoteAndEscape single-pass method and use in StringifyVisitor ([`c077f25`](https://github.com/com-vitthalmirji/toon4s/commit/c077f25f2db8d31318b75cd3f313570b752a5ba4)) by @vim89
- eliminate trim allocations in DelimitedValuesParser by trimming during building ([`757380e`](https://github.com/com-vitthalmirji/toon4s/commit/757380e3b7bca2edc3f58e0c3dc2c57de139e588)) by @vim89
- optimize SimpleJson.stringify and quote with while loops ([`81582b9`](https://github.com/com-vitthalmirji/toon4s/commit/81582b9f161a57a6a56ef20c20fbbd9ae65aeeda)) by @vim89
- add early exit optimization to extractTabularHeader ([`8cc34c7`](https://github.com/com-vitthalmirji/toon4s/commit/8cc34c70a76e51cdd3fd8d05e2c58a144e20426b)) by @vim89



### Chroe
- scalafmt ([`cfd0fa6`](https://github.com/com-vitthalmirji/toon4s/commit/cfd0fa61bb71e9b6d3b1497b9fe9802928fe5082)) by @vim89
- updated toon compare svg ([`d3e3028`](https://github.com/com-vitthalmirji/toon4s/commit/d3e302850227817840b330a5b2a551f1efb7af83)) by @vim89


## [0.3.2] - 2025-11-20


### Documentation
- update CHANGELOG.md for main [skip ci] ([`c4dcfab`](https://github.com/com-vitthalmirji/toon4s/commit/c4dcfab21bc2d35a063e5ed427c3f84b3a6e1014)) by @github-actions[bot]


## [0.3.1] - 2025-11-20


### Bug fixes
- Force sbt-ci-release to do full release via CI_RELEASE env ([`480e896`](https://github.com/com-vitthalmirji/toon4s/commit/480e896a06d025e9e436041bce5176a6c76edcb2)) by @vim89
- ci-release step exports both CI_COMMIT_TAG and BUILD_SOURCEBRANCH (alongside GITHUB_REF) with the actual tag being released. ([`07be7ec`](https://github.com/com-vitthalmirji/toon4s/commit/07be7ec387ae2963bee31e2669d8a4409e32bad6)) by @vim89
- Maven release namespace and doc prerequisites ([`c366254`](https://github.com/com-vitthalmirji/toon4s/commit/c36625445041ed697fca17d9524c2aba5239a65e)) by @vim89
- ci+release reuse or rerun CI before publishing, document dual Scala artifacts ([`750ef81`](https://github.com/com-vitthalmirji/toon4s/commit/750ef816f27cd53ef1c05a145a18b28677274767)) by @vim89



### Continuous Integration
- add scaladoc job and run main pushes for release reuse ([`90b0fb0`](https://github.com/com-vitthalmirji/toon4s/commit/90b0fb010884f08680a608127699c4e77a9780c9)) by @vim89
- add scaladoc job and run main pushes for release reuse ([`e91ff08`](https://github.com/com-vitthalmirji/toon4s/commit/e91ff084d41dc32fc01744a5bbbd4040ffd30663)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`1fb9e87`](https://github.com/com-vitthalmirji/toon4s/commit/1fb9e876974e58b1033180df4ea62752a3ed6028)) by @github-actions[bot]
- updated WORKFLOWS.md [skip-ci] [skip-release] ([`0e6841e`](https://github.com/com-vitthalmirji/toon4s/commit/0e6841e8baf5713474c5e4e7270ca1df37987666)) by @vim89
- fix Scaladoc examples blocking release ([`36a228b`](https://github.com/com-vitthalmirji/toon4s/commit/36a228b05d7880e9dde95a9ada849b75dc4c3e34)) by @vim89


## [0.3.0] - 2025-11-19


### Bug fixes
- Remove manual publishTo override, use sbt-ci-release defaults ([`5cbb704`](https://github.com/com-vitthalmirji/toon4s/commit/5cbb7045e0f2292629b3908bb7d57a5c748e5f54)) by @vim89
- Ensure tags always have successful releases ([`139e291`](https://github.com/com-vitthalmirji/toon4s/commit/139e29189d83443777b788a5c2e2bbdc232c59f1)) by @vim89
- Remove custom version logic that breaks sbt-ci-release ([`b723d20`](https://github.com/com-vitthalmirji/toon4s/commit/b723d206960fe51b1bc50a3fac36d79121f7c1c1)) by @vim89
- Add strict version validation in release workflow ([`03c4e22`](https://github.com/com-vitthalmirji/toon4s/commit/03c4e22179bfcf9da86f7d97b5e3570695714234)) by @vim89
- Strip whitespace from version string using xargs ([`ec38593`](https://github.com/com-vitthalmirji/toon4s/commit/ec38593e48bca22d5311b5fb240d7a14c228cc1b)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`2158688`](https://github.com/com-vitthalmirji/toon4s/commit/21586881707d9d3516723483245002822f8bccfe)) by @github-actions[bot]
- Add stack safety comment to TreeWalker dispatch ([`7af1d48`](https://github.com/com-vitthalmirji/toon4s/commit/7af1d4884d64a25278079259209d2bdb501289a3)) by @vim89
- update CHANGELOG.md for main [skip ci] ([`94b3a44`](https://github.com/com-vitthalmirji/toon4s/commit/94b3a4470684a67986b76a95fb6d565c12b9aee2)) by @github-actions[bot]



### Features
- Add visitor pattern for zero-overhead tree processing ([`bdf8b2d`](https://github.com/com-vitthalmirji/toon4s/commit/bdf8b2dc13441f1681529162395eabffde294789)) by @vim89
- Add snapshot release workflow ([`ee74d09`](https://github.com/com-vitthalmirji/toon4s/commit/ee74d099d0f4fa85b77e35c533ee81d06fa9c7b8)) by @vim89
- Configure clean SNAPSHOT versioning for Maven Central ([`7853553`](https://github.com/com-vitthalmirji/toon4s/commit/7853553163ab5cd1a5b711379f457f4bdb6b05c2)) by @vim89
- Add snapshot release workflow ([`d48d0a0`](https://github.com/com-vitthalmirji/toon4s/commit/d48d0a08dc8c15bd0318ce9cf088f0dc016ec562)) by @vim89


## [0.2.2] - 2025-11-10


### Documentation
- update CHANGELOG.md for main [skip ci] ([`09c447a`](https://github.com/com-vitthalmirji/toon4s/commit/09c447a234a177ebbc217ac282b43e6803e5d9f0)) by @github-actions[bot]


## [0.2.1] - 2025-11-10


### Bug fixes
- set GITHUB_REF env var for sbt-ci-release tag detection ([`e762bc4`](https://github.com/com-vitthalmirji/toon4s/commit/e762bc40e17b90d4b5a4fa8b105078e0f423b5c0)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`574ae62`](https://github.com/com-vitthalmirji/toon4s/commit/574ae623fc4363d33eb9a1dd08ae7329483b633c)) by @github-actions[bot]


## [0.2.0] - 2025-11-09


### Bug fixes
- auto-tag now triggers release and changelog workflows ([`e3812f3`](https://github.com/com-vitthalmirji/toon4s/commit/e3812f306c5eab19c311504437be64107d789fbb)) by @vim89
- add actions write permission to auto-tag workflow ([`303ee24`](https://github.com/com-vitthalmirji/toon4s/commit/303ee246eefacf7bf97d8fcc74f7931c3b864040)) by @vim89
- use repository_dispatch to trigger release workflows ([`ac28ac3`](https://github.com/com-vitthalmirji/toon4s/commit/ac28ac36287d815c2bc28a7de4b452ee571912a2)) by @vim89
- changelog triggers on repository_dispatch ([`6e8bb12`](https://github.com/com-vitthalmirji/toon4s/commit/6e8bb1253c5a0086bb52543db0af2a007df9e082)) by @vim89
- use env vars in github-script to avoid syntax errors ([`06f9e32`](https://github.com/com-vitthalmirji/toon4s/commit/06f9e32c51fd1a62c391bfb7e46228c8dcbbc12c)) by @vim89
- add pull-requests write permission for ci workflow ([`a8a5549`](https://github.com/com-vitthalmirji/toon4s/commit/a8a5549c56a946d04a9db681b63997a680192f98)) by @vim89
- changelog triggers on repository_dispatch ([`78a3af2`](https://github.com/com-vitthalmirji/toon4s/commit/78a3af20c29df1e9db3fd4b8b2fe6e7cf0534826)) [#17](https://github.com/com-vitthalmirji/toon4s/pull/17) by @vim89
- checkout exact tag ref for sbt-ci-release to detect release version ([`572b1da`](https://github.com/com-vitthalmirji/toon4s/commit/572b1da28a92dc3a1d026dc2f7fd7cc475c664d8)) by @vim89
- add required permissions for workflow triggers and PR sync ([`d9a56b6`](https://github.com/com-vitthalmirji/toon4s/commit/d9a56b69d72712d72aa2846a217c3a84e6eb8ba7)) by @vim89



### Documentation
- update CHANGELOG.md for main [skip ci] ([`3366b9a`](https://github.com/com-vitthalmirji/toon4s/commit/3366b9a3250c685871d1be04b75db6b89fb4db7d)) by @github-actions[bot]
- update CHANGELOG.md for main [skip ci] ([`d72a656`](https://github.com/com-vitthalmirji/toon4s/commit/d72a656130d998bde7eb18af5dcaccd85c2d4c30)) by @github-actions[bot]
- update CHANGELOG.md for main [skip ci] ([`1f8d148`](https://github.com/com-vitthalmirji/toon4s/commit/1f8d148c091c90ae4a180e86b17e1ae855330ac6)) by @github-actions[bot]
- test ([`a6578eb`](https://github.com/com-vitthalmirji/toon4s/commit/a6578eb171f149a863c004da5f21f4242bc48139)) by @vim89



### Features
- add commit hashes and PR links to changelog ([`ca99ed2`](https://github.com/com-vitthalmirji/toon4s/commit/ca99ed2b0d4a74ee554aa7ffc61adfce512714ac)) by @vim89
- enhance changelog to support forked PRs and show contributors ([`ca79b56`](https://github.com/com-vitthalmirji/toon4s/commit/ca79b5660b49e7ab96c4bb5141f42bf30eac45ad)) by @vim89
- changelog updates after release with auto PR branch sync ([`4f2d83b`](https://github.com/com-vitthalmirji/toon4s/commit/4f2d83baac2ae7290529f5ad91cf6de9462e8d0d)) by @vim89
- changelog updates after release with auto PR branch sync ([`d1c4ff2`](https://github.com/com-vitthalmirji/toon4s/commit/d1c4ff2243aa7145b21fb06cd21550ea79d20a3e)) [#21](https://github.com/com-vitthalmirji/toon4s/pull/21) by @vim89



### Chroe
- updated release notes ([`2b357ba`](https://github.com/com-vitthalmirji/toon4s/commit/2b357bab9291df81ff50c79c9ed8feb52caf9df0)) by @vim89


## [0.1.2] - 2025-11-09


### Bug fixes
- update github workflows and dependencies ([`6a5c667`](https://github.com/com-vitthalmirji/toon4s/commit/6a5c66718d3b9d75bb27ddac707336a3180212d1)) by @vim89
- auto-tag paths-ignore and ci duplication issues ([`a307025`](https://github.com/com-vitthalmirji/toon4s/commit/a307025340c9689372319a5f26f676c67b1f1158)) by @vim89


## [0.1.1] - 2025-11-09


### Bug fixes
- Simplify release.yml ([`e7d2c5c`](https://github.com/com-vitthalmirji/toon4s/commit/e7d2c5c558e5379aa4216bb8946b6935db5c7f9a)) by @vim89



### Chores
- run scalafmt ([`5c37b95`](https://github.com/com-vitthalmirji/toon4s/commit/5c37b953b39d4739f6c4676c8aa2c9f90859aae0)) by @He-Pin
- Add toonResult ([`9ab7e09`](https://github.com/com-vitthalmirji/toon4s/commit/9ab7e096a3c99f3f2379dfb2adf3773218e59bfb)) by @He-Pin
- Rewrite ToonResult in Scala ([`02fadc9`](https://github.com/com-vitthalmirji/toon4s/commit/02fadc925c35941c5273026cbe92dd73c45da10b)) by @He-Pin



### Documentation
- [skip ci] [skip release] ([`0653a0b`](https://github.com/com-vitthalmirji/toon4s/commit/0653a0b15f399b548da7d309e8985012c970b728)) by @vim89
- update CHANGELOG.md [skip ci] ([`2ab0e03`](https://github.com/com-vitthalmirji/toon4s/commit/2ab0e03be370d5368c13cf94a567f69eb53599c5)) by @github-actions[bot]
- update CHANGELOG.md [skip ci] ([`667f00f`](https://github.com/com-vitthalmirji/toon4s/commit/667f00f9f8917b23462a5eff10be31a5f939df5f)) by @github-actions[bot]
- Update README to reflect JVM support instead of Scala ([`3f66504`](https://github.com/com-vitthalmirji/toon4s/commit/3f665048c7ffb19a573977fa14daa5ea67bd0b6e)) by @vim89
- update CHANGELOG.md [skip ci] ([`b2ad356`](https://github.com/com-vitthalmirji/toon4s/commit/b2ad356089a43d3a0ca0a92fb11a638becf51763)) by @github-actions[bot]
- update CHANGELOG.md [skip ci] ([`667ec86`](https://github.com/com-vitthalmirji/toon4s/commit/667ec86851bedc4835eec8cef1c348608626acdc)) by @github-actions[bot]
- Updated README.md and SCALA-TOON-SPECIFICATION.md ([`5b50d69`](https://github.com/com-vitthalmirji/toon4s/commit/5b50d690a970e628e90cff771a271c88c4eddc01)) by @vim89
- update CHANGELOG.md [skip ci] ([`d4afaab`](https://github.com/com-vitthalmirji/toon4s/commit/d4afaab2a5996390f1d8d37118369cf50b2d3120)) by @github-actions[bot]



### Features
- add workflow_dispatch trigger for manual releases ([`f7e8ad5`](https://github.com/com-vitthalmirji/toon4s/commit/f7e8ad5fc8c737625e17f445f511d9f615a44a73)) by @vim89



### Chroe
- updated benchmarks to log in CI for forked repo PR and comment on PRs ([`54a33b5`](https://github.com/com-vitthalmirji/toon4s/commit/54a33b5db1f9f7145b10ca2891bc67d2c73def64)) by @vim89
- Scaladocs bug-fixes ([`e02ce50`](https://github.com/com-vitthalmirji/toon4s/commit/e02ce508630b852d232404eb6ce1bf5cba169880)) by @vim89
- Fix scaladocs issue ([`bf92e69`](https://github.com/com-vitthalmirji/toon4s/commit/bf92e698ccb7a0789496847cdb71356ed5e60d72)) by @vim89


## [0.1.0] - 2025-11-08


### Docs
- add deep links, quoting table + diagram; CLI: --stats flag ([`3a3abb6`](https://github.com/com-vitthalmirji/toon4s/commit/3a3abb6b1aa49000f1dee6f199901afafaa47913)) by @vim89



### Documentation
- update CHANGELOG.md [skip ci] ([`77b486c`](https://github.com/com-vitthalmirji/toon4s/commit/77b486c7cb8daaafab3f7337f66cdb29ba2a8388)) by @github-actions[bot]
- update CHANGELOG.md [skip ci] ([`078af0e`](https://github.com/com-vitthalmirji/toon4s/commit/078af0e41389eef744de3cbaf189b28aeedf90b7)) by @github-actions[bot]
- update CHANGELOG.md [skip ci] ([`1b59f7d`](https://github.com/com-vitthalmirji/toon4s/commit/1b59f7d6cbf33d1da446987513eb0ee806d75d6d)) by @github-actions[bot]
- update CHANGELOG.md [skip ci] ([`e6d4e62`](https://github.com/com-vitthalmirji/toon4s/commit/e6d4e62a1aa17411b67bd7552a4a80d4f43b43c8)) by @github-actions[bot]
- update CHANGELOG.md [skip ci] ([`50d94d8`](https://github.com/com-vitthalmirji/toon4s/commit/50d94d82fb497319520a6891b5c6132d13d6b737)) by @github-actions[bot]
- update CHANGELOG.md [skip ci] ([`1e75de6`](https://github.com/com-vitthalmirji/toon4s/commit/1e75de6686bb85943907acde81529499a8092ec1)) by @github-actions[bot]
- update CHANGELOG.md [skip ci] ([`56d674d`](https://github.com/com-vitthalmirji/toon4s/commit/56d674d9163630f304c142a4a218237eba63d459)) by @github-actions[bot]
- update CHANGELOG.md [skip ci] ([`644342d`](https://github.com/com-vitthalmirji/toon4s/commit/644342d24c3f340b5b97b20be0b0ec6a2586d7f9)) by @github-actions[bot]



### Features
- feat: initial TOON format implementation. ([`39d0973`](https://github.com/com-vitthalmirji/toon4s/commit/39d0973d6b0b68c22f724b432a84414466c0eee5)) by @vim89
- feat: initial TOON format implementation. ([`30e7e05`](https://github.com/com-vitthalmirji/toon4s/commit/30e7e0536992a453c9f599018d35dbd1a94d9d8a)) by @vim89
- feat: initial TOON format implementation. ([`3f7a1a9`](https://github.com/com-vitthalmirji/toon4s/commit/3f7a1a9c8316ed3a6612fc669b8f746727052e3e)) by @vim89
- feat: initial TOON format implementation. ([`bd896f4`](https://github.com/com-vitthalmirji/toon4s/commit/bd896f4d67d4e20ff5a760518c0ad7c46fd1b3b1)) by @vim89
- feat: initial TOON format implementation. ([`efbf8ae`](https://github.com/com-vitthalmirji/toon4s/commit/efbf8ae7913030b2a5cb92ae6ce0e8d710e186db)) by @vim89
- feat: initial TOON format implementation. ([`f128e46`](https://github.com/com-vitthalmirji/toon4s/commit/f128e4645c17ed0aaca306250801cd44b7347295)) by @vim89
- feat: add line/column info to decode errors ([`ebb8569`](https://github.com/com-vitthalmirji/toon4s/commit/ebb856989c235316a1bf517bc4f6dd6366d4db68)) by @vim89
- feat: add line/column info to decode errors ([`164367a`](https://github.com/com-vitthalmirji/toon4s/commit/164367a53b584ac28ff8080d146262583bdbe550)) by @vim89
- feat: add line/column info to decode errors ([`75bcf2c`](https://github.com/com-vitthalmirji/toon4s/commit/75bcf2c4ac5bdeac5c2505ccf70912e534180ba4)) by @vim89
- feat: add line/column info to decode errors ([`b673683`](https://github.com/com-vitthalmirji/toon4s/commit/b673683dafb5d73701be41f86213356ac0d88158)) by @vim89
- Built from the ground up with idiomatic Scala, toon4s delivers: ([`6ab3f93`](https://github.com/com-vitthalmirji/toon4s/commit/6ab3f939a285335e49d08028fc3a18b970bf19b0)) by @vim89
- Built from the ground up with idiomatic Scala, toon4s delivers: ([`5d82210`](https://github.com/com-vitthalmirji/toon4s/commit/5d822102b7fc0140fafb341bf0538e97e89d6199)) by @vim89
- Built from the ground up with idiomatic Scala, toon4s delivers: ([`916a7c7`](https://github.com/com-vitthalmirji/toon4s/commit/916a7c76c94210ef61091831eee6f837773a49cd)) by @vim89
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`c3286f8`](https://github.com/com-vitthalmirji/toon4s/commit/c3286f8e2328352cfe51dd7bddf3d6b270f140d5)) by @vim89
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`cd62a96`](https://github.com/com-vitthalmirji/toon4s/commit/cd62a96c955f28cabf3352d547bb7cc27ff88900)) by @vim89
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`a3d1c89`](https://github.com/com-vitthalmirji/toon4s/commit/a3d1c8964a056cc7cd58ff3af3af2c8bf29dd884)) by @vim89
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`83ad3f1`](https://github.com/com-vitthalmirji/toon4s/commit/83ad3f1ec1672ed3216376935ffbca8465818623)) by @vim89
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`13cc026`](https://github.com/com-vitthalmirji/toon4s/commit/13cc0265f41ba3e64c6631d6497098212ed46931)) by @vim89
- toon4s: Token-Oriented Object Notation for Scala ([`c13ee97`](https://github.com/com-vitthalmirji/toon4s/commit/c13ee973dbe1ee39729ea97a060f576b27d85fa7)) by @vim89
- toon4s: Token-Oriented Object Notation for Scala ([`a044adb`](https://github.com/com-vitthalmirji/toon4s/commit/a044adb6c6e837dd1639d146b4ee7852e4430f16)) by @vim89
- toon4s: Token-Oriented Object Notation for Scala ([`8e5fde1`](https://github.com/com-vitthalmirji/toon4s/commit/8e5fde1a21634e61a4331e1caaeabbdf852aa9b9)) by @vim89
- toon4s: Token-Oriented Object Notation for Scala ([`2f55602`](https://github.com/com-vitthalmirji/toon4s/commit/2f55602a170b4429ad696edf7c9f950d7a51bc82)) by @vim89


