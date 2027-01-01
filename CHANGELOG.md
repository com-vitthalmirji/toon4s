# Changelog

## [0.13.1] - 2027-01-01


### Bug fixes
- keep values out of error messages (#273) ([`4c2d7b4`](https://github.com/com-vitthalmirji/toon4s/commit/4c2d7b4f98bd5126e9f796a08ae438cb898b3b05)) by @Ayush21-AI



### Other
- pr_number: ([`ff55f4c`](https://github.com/com-vitthalmirji/toon4s/commit/ff55f4cdfa26ac4f393a194b48274989ea115017)) [#285](https://github.com/com-vitthalmirji/toon4s/pull/285) by @vim89


## [0.13.0] - 2026-12-27


### Features
- add fold to ToonResult and deprecate its nullable getters (#235) ([`70ba5f2`](https://github.com/com-vitthalmirji/toon4s/commit/70ba5f22ad7f0df8bddf4c026388a6559e370dcf)) by @Ayush21-AI



### Continuous Integration
- release on a minor and on demand, and point the compatibility baseline at the last published version ([`ca07918`](https://github.com/com-vitthalmirji/toon4s/commit/ca07918773b2beea050e69ba94b65ee2f53962fd)) by @vim89
- give each release tag its own group and add a fortnightly floor for unreleased fixes ([`78df40e`](https://github.com/com-vitthalmirji/toon4s/commit/78df40e683570e824fc760a36d4c0f243bcbc0e2)) by @vim89
- say which commit types were left out of the release rules and why ([`d9f109b`](https://github.com/com-vitthalmirji/toon4s/commit/d9f109b40e7387bf51630d30406bab681f19443d)) by @vim89



### Other
- pr_number: ([`24b65fe`](https://github.com/com-vitthalmirji/toon4s/commit/24b65fe54df54bc8280e7db6c1bc730da6fbc387)) [#287](https://github.com/com-vitthalmirji/toon4s/pull/287) by @vim89
- Merge branch 'main' into feat/java-result-fold ([`765432e`](https://github.com/com-vitthalmirji/toon4s/commit/765432ee77a93a978dc11123a4aa813eca7c821e)) by @vim89
- pr_number: ([`884eaaa`](https://github.com/com-vitthalmirji/toon4s/commit/884eaaa62017135fa552a9025a04a12676dd6a8e)) [#260](https://github.com/com-vitthalmirji/toon4s/pull/260) by @vim89


## [0.12.2] - 2026-12-27


### Continuous Integration
- order the changelog by what a reader needs and stop it listing its own commits ([`451746f`](https://github.com/com-vitthalmirji/toon4s/commit/451746ff84a50a9c66c811b0dbad80ebc7ec0aa5)) by @vim89



### Other
- pr_number: ([`dfc2e6e`](https://github.com/com-vitthalmirji/toon4s/commit/dfc2e6ebb3ecf84beec8ccbf848c20bfaf4caa46)) [#289](https://github.com/com-vitthalmirji/toon4s/pull/289) by @vim89


## [0.12.1] - 2026-12-27


### Tests
- test the escapes of a quoted string (#193) ([`cbacecb`](https://github.com/com-vitthalmirji/toon4s/commit/cbacecbd7ae8f2860a351c3af6407fab4065e31d)) by @Ayush21-AI



### Other
- pr_number: ([`e3e06d9`](https://github.com/com-vitthalmirji/toon4s/commit/e3e06d9a1e9098aaee676b99a3fe23d9868de352)) [#222](https://github.com/com-vitthalmirji/toon4s/pull/222) by @vim89


## [0.12.0] - 2026-12-27


### Features
- add Toon.checkRows to find missing rows (#257) ([`440e2ff`](https://github.com/com-vitthalmirji/toon4s/commit/440e2ff3543f5095b95cdb3e1d2f79f1f7a8eef7)) by @Ayush21-AI



### Bug fixes
- keep the decode error when a count error has no header line ([`752418e`](https://github.com/com-vitthalmirji/toon4s/commit/752418eed99a09e9bff8336b237f48a82c00f6b1)) by @vim89



### Other
- pr_number: ([`5fbc5af`](https://github.com/com-vitthalmirji/toon4s/commit/5fbc5af858dd564ea20236530f8031f65e047045)) [#276](https://github.com/com-vitthalmirji/toon4s/pull/276) by @vim89


## [0.11.12] - 2026-12-27


### Continuous Integration
- bump scala-cli-setup, the pinned version fails to install ([`18d490b`](https://github.com/com-vitthalmirji/toon4s/commit/18d490bfd37b656eb46c320f772b6f7f6af30fcc)) by @vim89



### Other
- pr_number: ([`b7e45dd`](https://github.com/com-vitthalmirji/toon4s/commit/b7e45ddf57366320e2c4b7233269b11373625578)) [#286](https://github.com/com-vitthalmirji/toon4s/pull/286) by @vim89


## [0.11.11] - 2026-12-27


### Bug fixes
- limit the nesting depth in encode and in the JSON parser (#174) ([`59280b5`](https://github.com/com-vitthalmirji/toon4s/commit/59280b5f85389755f526fbf6b876b01fd13ffad6)) by @Ayush21-AI
- keep the EncodeOptions constructor and copy that 0.11.1 published ([`7aaedf5`](https://github.com/com-vitthalmirji/toon4s/commit/7aaedf5f6bfe55d3f7879b7aeee9b6707faee0fe)) by @vim89



### Other
- pr_number: ([`df361d7`](https://github.com/com-vitthalmirji/toon4s/commit/df361d76cbb7fd29ee22d9fd59c4d4c4d8af4bf0)) [#223](https://github.com/com-vitthalmirji/toon4s/pull/223) by @vim89


## [0.11.10] - 2026-12-27


### Bug fixes
- skip comment lines and quote strings that start with # (#150) ([`c0535d4`](https://github.com/com-vitthalmirji/toon4s/commit/c0535d41f987cc5d32ef8232e78fc5bff430727f)) by @Ayush21-AI



### Other
- pr_number: ([`3ef2955`](https://github.com/com-vitthalmirji/toon4s/commit/3ef2955f1851ea4a8c01feb185ef231b1f192253)) [#284](https://github.com/com-vitthalmirji/toon4s/pull/284) by @vim89


## [0.11.9] - 2026-12-27


### Other
- make the document of a decode error optional ([`288d0c2`](https://github.com/com-vitthalmirji/toon4s/commit/288d0c262fbcc3040deff81a713ed5fa1f7d420b)) by @Ayush21-AI
- pr_number: ([`ce62f5f`](https://github.com/com-vitthalmirji/toon4s/commit/ce62f5f8295580f0e902a05dc9dd6267e64a6b5e)) [#225](https://github.com/com-vitthalmirji/toon4s/pull/225) by @vim89


## [0.11.8] - 2026-12-27


### Bug fixes
- move only the files of committed task attempts (#205) ([`35b6a7a`](https://github.com/com-vitthalmirji/toon4s/commit/35b6a7a037ce97ac0a8f056e231b57fb454d8941)) by @Ayush21-AI
- publish regular files only (#205) ([`6c6b86f`](https://github.com/com-vitthalmirji/toon4s/commit/6c6b86f15f308067d73bd31c6724a882f09be604)) by @Ayush21-AI
- keep the files of earlier applications on append (#227) ([`107088e`](https://github.com/com-vitthalmirji/toon4s/commit/107088e0bee059eb870a7d1cff9e4f50e38d4c0c)) by @Ayush21-AI



### Documentation
- a failed rename can leave part of a write in the output (#161) ([`db4a3ff`](https://github.com/com-vitthalmirji/toon4s/commit/db4a3ffa556aa7ad45a04e4ecef5242405434314)) by @Ayush21-AI



### Other
- pr_number: ([`af486ba`](https://github.com/com-vitthalmirji/toon4s/commit/af486ba0158e9b2c29d0f9cb246cb8b13787a937)) [#226](https://github.com/com-vitthalmirji/toon4s/pull/226) by @vim89


## [0.11.7] - 2026-12-27


### Bug fixes
- limit the depth of dotted keys and expand each value once (#198) ([`7324a46`](https://github.com/com-vitthalmirji/toon4s/commit/7324a466725e1689f10b95aad39ad8e48842524b)) by @Ayush21-AI



### Other
- pr_number: ([`4ccb132`](https://github.com/com-vitthalmirji/toon4s/commit/4ccb13234043e4838efe0320135355fefb512c15)) [#224](https://github.com/com-vitthalmirji/toon4s/pull/224) by @vim89


## [0.11.6] - 2026-12-27


### Chores
- deprecate ImmutableDecoders (#216) ([`a37b3a7`](https://github.com/com-vitthalmirji/toon4s/commit/a37b3a709d274e93248596c819b4fae22378da8a)) by @Ayush21-AI



### Other
- pr_number: ([`f96d077`](https://github.com/com-vitthalmirji/toon4s/commit/f96d0777373a1c42511ad57bb556c559b5c91440)) [#250](https://github.com/com-vitthalmirji/toon4s/pull/250) by @vim89


## [0.11.5] - 2026-12-26


### Bug fixes
- apply the TOON 4.4 token and Unicode rules (#152) ([`9bee5f9`](https://github.com/com-vitthalmirji/toon4s/commit/9bee5f9a701400e1d3a0d59582c7cd6bfcc112c6)) by @Ayush21-AI



### Other
- pr_number: ([`3953b90`](https://github.com/com-vitthalmirji/toon4s/commit/3953b90b3b0a54c961315a9ff28c0af0463cdbf3)) [#184](https://github.com/com-vitthalmirji/toon4s/pull/184) by @vim89


## [0.11.4] - 2026-12-25


### Continuous Integration
- compare only the pin that tracks upstream ([`46a22ca`](https://github.com/com-vitthalmirji/toon4s/commit/46a22ca619ae742b68fb7c8e2d98dde0ef9452c9)) by @vim89



### Other
- pr_number: ([`d7157e8`](https://github.com/com-vitthalmirji/toon4s/commit/d7157e8b945d811c540fe5247e58ec7a71d743ff)) [#220](https://github.com/com-vitthalmirji/toon4s/pull/220) by @vim89


## [0.11.3] - 2026-12-25


### Continuous Integration
- report when the pinned spec commit falls behind upstream ([`458b6c6`](https://github.com/com-vitthalmirji/toon4s/commit/458b6c68a5ff26a55935973aa326430005ff4e1e)) by @vim89



### Other
- pr_number: ([`f79de83`](https://github.com/com-vitthalmirji/toon4s/commit/f79de837f3208c7c74c87ef5fc37c28f59f05be8)) [#217](https://github.com/com-vitthalmirji/toon4s/pull/217) by @vim89


## [0.11.2] - 2026-12-25


### Documentation
- cleanup ([`447bde1`](https://github.com/com-vitthalmirji/toon4s/commit/447bde199ec48f56b6b7f36fec470cd8717fcfb2)) by @vim89


## [0.11.1] - 2026-12-25


### Bug fixes
- write the same shortest digits for doubles on every JDK (#157) ([`474311a`](https://github.com/com-vitthalmirji/toon4s/commit/474311a90be81f68a509247edbd334aee7ab89c5)) by @Ayush21-AI



### Other
- pr_number: ([`e58039a`](https://github.com/com-vitthalmirji/toon4s/commit/e58039a8ee744f90153026964831591be3fae343)) [#183](https://github.com/com-vitthalmirji/toon4s/pull/183) by @vim89


## [0.11.0] - 2026-12-25


### Features
- decode the good documents and report the bad ones (#177) ([`d9fa285`](https://github.com/com-vitthalmirji/toon4s/commit/d9fa2854f790a062e6fa940ff8c16e5a39027ede)) by @Ayush21-AI



### Other
- pr_number: ([`a80dfbc`](https://github.com/com-vitthalmirji/toon4s/commit/a80dfbce577690799718abc31bbb00fe54982542)) [#186](https://github.com/com-vitthalmirji/toon4s/pull/186) by @vim89


## [0.10.2] - 2026-12-25


### Bug fixes
- decide the exit code in main (#158) ([`5f2ba23`](https://github.com/com-vitthalmirji/toon4s/commit/5f2ba238fef9ef1df0e0229f65e78631c5250d61)) by @Ayush21-AI



### Other
- pr_number: ([`23fcdcf`](https://github.com/com-vitthalmirji/toon4s/commit/23fcdcfc89aa71b197b7a7e4c83792795dac55a2)) [#187](https://github.com/com-vitthalmirji/toon4s/pull/187) by @vim89


## [0.10.1] - 2026-12-25


### Continuous Integration
- stop deleting tags that have no github release ([`2267528`](https://github.com/com-vitthalmirji/toon4s/commit/2267528fe247c8b0b3a163db2ad519bf6e0fffb6)) by @vim89


## [0.10.0] - 2026-12-25


### Features
- convert between JSON text and TOON from Java (#159) ([`4ac2eb0`](https://github.com/com-vitthalmirji/toon4s/commit/4ac2eb0b1a4c11afaf62d9624e0086de691f9f0c)) by @Ayush21-AI
- add encode-time value replacer ([`5596f65`](https://github.com/com-vitthalmirji/toon4s/commit/5596f6507214188edbf85ba8817dfc44cef0cf85)) by @anish1206
- support nested field groups in tabular arrays (#148) ([`7ca9deb`](https://github.com/com-vitthalmirji/toon4s/commit/7ca9debd3fc28cae5eb0d8a89f3303fd1c35f226)) by @saurabh12nxf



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



### Tests
- normalize line endings in NestedTabularGroupsSpec encoder expectations (#148) ([`7b24ad5`](https://github.com/com-vitthalmirji/toon4s/commit/7b24ad58882385bf2f1fd5cf030a56ec61e7e984)) by @saurabh12nxf



### Other
- pr_number: ([`76b006b`](https://github.com/com-vitthalmirji/toon4s/commit/76b006beefe9bfe3bc423fae6e087059c5d28d6a)) [#180](https://github.com/com-vitthalmirji/toon4s/pull/180) by @vim89
- pr_number: ([`ed7cb16`](https://github.com/com-vitthalmirji/toon4s/commit/ed7cb163ed61a1fccdfadc46834e8e710a5c0f75)) [#182](https://github.com/com-vitthalmirji/toon4s/pull/182) by @vim89
- pr_number: ([`05ae886`](https://github.com/com-vitthalmirji/toon4s/commit/05ae88678bb43cce04ac72b5369ccb52aa7821d0)) [#166](https://github.com/com-vitthalmirji/toon4s/pull/166) by @vim89
- pr_number: ([`5b4807f`](https://github.com/com-vitthalmirji/toon4s/commit/5b4807f2d2fe372b82646926018dee43e287f222)) [#170](https://github.com/com-vitthalmirji/toon4s/pull/170) by @vim89
- pr_number: ([`0e1025b`](https://github.com/com-vitthalmirji/toon4s/commit/0e1025b19efe7e6a499860c4fe8692ead318439b)) [#169](https://github.com/com-vitthalmirji/toon4s/pull/169) by @vim89
- format encode-time replacer files ([`77ab14d`](https://github.com/com-vitthalmirji/toon4s/commit/77ab14d3816c2556260ce90b70623beb0d93f22e)) by @anish1206
- pr_number: ([`5334303`](https://github.com/com-vitthalmirji/toon4s/commit/5334303dd7884f3c101ec6c8f5664f6c6e5961e6)) [#179](https://github.com/com-vitthalmirji/toon4s/pull/179) by @vim89
- pr_number: ([`4821e92`](https://github.com/com-vitthalmirji/toon4s/commit/4821e92c03f6cb79a65413b78a27375f74baaa31)) [#185](https://github.com/com-vitthalmirji/toon4s/pull/185) by @vim89
- pr_number: ([`49c1661`](https://github.com/com-vitthalmirji/toon4s/commit/49c1661876182b31eda546299372851d3f051461)) [#189](https://github.com/com-vitthalmirji/toon4s/pull/189) by @vim89
- format EmptyArrayAndCellParitySpec (#153) ([`63a83b9`](https://github.com/com-vitthalmirji/toon4s/commit/63a83b9d15191350b3ab96184bdeb8d70d21b731)) by @saurabh12nxf
- pr_number: ([`7033f48`](https://github.com/com-vitthalmirji/toon4s/commit/7033f48b2b34fb61e734c102ef3c4768637eb1a1)) [#190](https://github.com/com-vitthalmirji/toon4s/pull/190) by @vim89
- Merge remote-tracking branch 'origin/main' into feat/148-nested-tabular-field-groups ([`b44f53b`](https://github.com/com-vitthalmirji/toon4s/commit/b44f53bc731263c868224e091d31fbdd901c3cc3)) by @vim89
- pr_number: ([`3189db3`](https://github.com/com-vitthalmirji/toon4s/commit/3189db32caf9bf78c256df3900bded7cfdd1ef3b)) [#188](https://github.com/com-vitthalmirji/toon4s/pull/188) by @vim89


## [0.9.6] - 2026-12-24


### Bug fixes
- reject input that is not valid UTF-8 (#154) ([`cffc5a7`](https://github.com/com-vitthalmirji/toon4s/commit/cffc5a79484c2210c0273894ddd373bcdb31537f)) by @Ayush21-AI
- encode java.sql.Date and java.sql.Time as local values (#163) ([`09ecfda`](https://github.com/com-vitthalmirji/toon4s/commit/09ecfda3fa2c2f37559bfa8fe63d104d6a2f4844)) by @Ayush21-AI
- use the exponent form when a number is shorter that way (#165) ([`ab94e55`](https://github.com/com-vitthalmirji/toon4s/commit/ab94e556a9a86386686c3960906c414e7f10b48b)) by @Ayush21-AI
- reject map keys that become the same field name (#164) ([`6c57e3b`](https://github.com/com-vitthalmirji/toon4s/commit/6c57e3b2cb4db43a3ec2d120a71ab9f8c8908827)) by @Ayush21-AI



### Performance
- do not rebuild field indices of nested structs per row (#178) ([`98f86c6`](https://github.com/com-vitthalmirji/toon4s/commit/98f86c6a4cea070788d2a4113cb68e636b92615a)) by @Ayush21-AI



### Tests
- run the TOON 4.4 conformance fixtures (#147) ([`a3eb828`](https://github.com/com-vitthalmirji/toon4s/commit/a3eb828a40b08ad01bf0efebd81e235a71b2d103)) by @Ayush21-AI
- record how pending 4.4 cases fail and compare field order (#147) ([`47d80a6`](https://github.com/com-vitthalmirji/toon4s/commit/47d80a6c3fff64c70af0168dffbd161def0034a8)) by @Ayush21-AI
- record the error type of pending 4.4 cases (#147) ([`2cf04ec`](https://github.com/com-vitthalmirji/toon4s/commit/2cf04ecfed92a84e725b1fd3a8976cdc326dbe98)) by @Ayush21-AI
- name the input when encoding fails (#165) ([`ebec9a1`](https://github.com/com-vitthalmirji/toon4s/commit/ebec9a13d8bdf8228ca396f40c30670485c6d870)) by @Ayush21-AI



### Other
- pr_number: ([`2d0d1f5`](https://github.com/com-vitthalmirji/toon4s/commit/2d0d1f5d43fe9014938c27cd1bbaae45fe62f331)) [#171](https://github.com/com-vitthalmirji/toon4s/pull/171) by @vim89
- pr_number: ([`934854e`](https://github.com/com-vitthalmirji/toon4s/commit/934854ea3f77361c61f10269c551fe6ed962ae87)) [#172](https://github.com/com-vitthalmirji/toon4s/pull/172) by @vim89
- pr_number: ([`bc31fc0`](https://github.com/com-vitthalmirji/toon4s/commit/bc31fc01b78fb3b5f0e4ed579479c0d27e47b7ee)) [#167](https://github.com/com-vitthalmirji/toon4s/pull/167) by @vim89
- pr_number: ([`f4827dc`](https://github.com/com-vitthalmirji/toon4s/commit/f4827dc6bedb0d7cd8f41200e200901c499d4332)) [#173](https://github.com/com-vitthalmirji/toon4s/pull/173) by @vim89
- pr_number: ([`7025d59`](https://github.com/com-vitthalmirji/toon4s/commit/7025d59a56a88f1a8916c63add28d41ce586c8be)) [#181](https://github.com/com-vitthalmirji/toon4s/pull/181) by @vim89
- pr_number: ([`1097ae2`](https://github.com/com-vitthalmirji/toon4s/commit/1097ae24e4a29a6e45dc8d79d58d4c22f0e603d2)) [#168](https://github.com/com-vitthalmirji/toon4s/pull/168) by @vim89


## [0.9.5] - 2026-12-23


### Documentation
- explain idempotency keys for writeToLlmPartitions (#72) ([`abb86e2`](https://github.com/com-vitthalmirji/toon4s/commit/abb86e25749dc0347d3eada4d6cfc8b01df2eb16)) by @kannupriyakalra



### Tests
- cover the DataSource V2 write commit failure and abort paths (#73) ([`097aad2`](https://github.com/com-vitthalmirji/toon4s/commit/097aad2c0fbd0ce8e2cceaa59e5c14dab5f4f3e0)) by @kannupriyakalra
- format ToonDataSourceV2AbortTest ([`d7f653f`](https://github.com/com-vitthalmirji/toon4s/commit/d7f653fbd7453f4ad51fded2037b9d2b8b3af341)) by @kannupriyakalra



### Other
- Explain when retries can send duplicates ([`dd9b85d`](https://github.com/com-vitthalmirji/toon4s/commit/dd9b85d3bc1821e2bd233a23f2da9ce2cfc3a5d3)) by @vim89
- pr_number: ([`c35f3ea`](https://github.com/com-vitthalmirji/toon4s/commit/c35f3ea8c5f097610ed9bac55bc0020a112f0da1)) [#142](https://github.com/com-vitthalmirji/toon4s/pull/142) by @vim89
- Clarify the first rename failure test ([`0edec18`](https://github.com/com-vitthalmirji/toon4s/commit/0edec18ba8f35a9944a3bee249f2b590706163cd)) by @vim89
- pr_number: ([`257aad3`](https://github.com/com-vitthalmirji/toon4s/commit/257aad3c7dc0e3738f5bb6d27e8200617162266a)) [#145](https://github.com/com-vitthalmirji/toon4s/pull/145) by @vim89


## [0.9.4] - 2026-11-04


### Documentation
- add a first contribution section to CONTRIBUTING (#117) ([`67aab5c`](https://github.com/com-vitthalmirji/toon4s/commit/67aab5c1530aaa0c0f5f66ae7798559876d77229)) by @kannupriyakalra
- add a runnable scala-cli quickstart example (#115) ([`78b3237`](https://github.com/com-vitthalmirji/toon4s/commit/78b32376080621055d722fdb922907f0b080ca3f)) by @kannupriyakalra



### Build System
- add Scala Steward configuration (#113) ([`d29eac6`](https://github.com/com-vitthalmirji/toon4s/commit/d29eac6b81f05e752edf76230ba86e021a7c860d)) by @kannupriyakalra



### Tests
- cover option parsing, round trips and failure paths (#105) ([`c5b3f59`](https://github.com/com-vitthalmirji/toon4s/commit/c5b3f5965e4569cb1066b5dc1214e9f12a680d73)) by @kannupriyakalra
- format MainSpec ([`67dc30f`](https://github.com/com-vitthalmirji/toon4s/commit/67dc30f059af6201f1fa2a1e9c4df8281f1e41df)) by @kannupriyakalra



### Other
- pr_number: ([`3d5f220`](https://github.com/com-vitthalmirji/toon4s/commit/3d5f220061fd86e60d24ce9e4d1a36f629db285e)) [#139](https://github.com/com-vitthalmirji/toon4s/pull/139) by @vim89
- pr_number: ([`90ffac8`](https://github.com/com-vitthalmirji/toon4s/commit/90ffac801ab5f6620216b66dc7556727fbb31722)) [#140](https://github.com/com-vitthalmirji/toon4s/pull/140) by @vim89
- pr_number: ([`a6de7b9`](https://github.com/com-vitthalmirji/toon4s/commit/a6de7b9b5b9a46f9b40b023d8aa553fb62d85f2f)) [#141](https://github.com/com-vitthalmirji/toon4s/pull/141) by @vim89
- add a parser for workload measurement logs (#71) ([`7d78642`](https://github.com/com-vitthalmirji/toon4s/commit/7d78642c4213242b7c9ff53c974ca56ef39062a5)) by @kannupriyakalra
- pr_number: ([`1f0b0e7`](https://github.com/com-vitthalmirji/toon4s/commit/1f0b0e734d6674b544f97e877788c0326dd00587)) [#143](https://github.com/com-vitthalmirji/toon4s/pull/143) by @vim89
- pr_number: ([`b890fde`](https://github.com/com-vitthalmirji/toon4s/commit/b890fdee4bf368ee4cc0677ac4983cb9e9a84c97)) [#144](https://github.com/com-vitthalmirji/toon4s/pull/144) by @vim89


## [0.9.3] - 2026-10-20


### Other
- separate java interop normalization from the general json dispatcher ([`d46453b`](https://github.com/com-vitthalmirji/toon4s/commit/d46453b3c9f85a07961e6cdbbd7427581fe4185c)) by @vim89
- stop retrying a chunk once it has already reached the llm ([`52989d0`](https://github.com/com-vitthalmirji/toon4s/commit/52989d0681cfdb87e2595f0dcb63bc2f78cde1be)) by @vim89
- pr_number: ([`9486599`](https://github.com/com-vitthalmirji/toon4s/commit/9486599334d30b66b198bcf0eb1645289f4228af)) [#138](https://github.com/com-vitthalmirji/toon4s/pull/138) by @vim89


## [0.9.2] - 2026-10-20


### Build System
- build with Scala 3.3.8 LTS (#111) ([`56f0f51`](https://github.com/com-vitthalmirji/toon4s/commit/56f0f513bb3c5299a4b3b9ef3f0395fa647cccaa)) by @kannupriyakalra



### Tests
- test the Scala 2.13 version the build publishes with (#109) ([`83092d3`](https://github.com/com-vitthalmirji/toon4s/commit/83092d34636a03c76da890ea9a61f79cb2bf6f5b)) by @kannupriyakalra



### Other
- escape strings in the streaming encoder (#99) (#119) ([`5dc515c`](https://github.com/com-vitthalmirji/toon4s/commit/5dc515c42276bd4f6c0a15c1cf8c3997f773c9ea)) [#119](https://github.com/com-vitthalmirji/toon4s/pull/119) by @kannupriyakalra
- show the error location in CLI decode errors (#100) ([`9810c6a`](https://github.com/com-vitthalmirji/toon4s/commit/9810c6a5e686881ea725e7f4e74ad3d10459b61f)) by @kannupriyakalra
- pr_number: ([`649132d`](https://github.com/com-vitthalmirji/toon4s/commit/649132d856e447cda93665fd2ea664fa7241a67b)) [#120](https://github.com/com-vitthalmirji/toon4s/pull/120) by @vim89
- reject unknown --tokenizer values in the CLI (#103) ([`13fa36b`](https://github.com/com-vitthalmirji/toon4s/commit/13fa36befc779533e27fb0b6d1ac11340ff473cc)) by @kannupriyakalra
- format the tokenizer option spec ([`4787cf6`](https://github.com/com-vitthalmirji/toon4s/commit/4787cf6b2dd28a4f18d446185f16d9e902e7abc2)) by @kannupriyakalra
- pr_number: ([`6c974d1`](https://github.com/com-vitthalmirji/toon4s/commit/6c974d1a1e9715b7857a9912b6e9804b0cb17689)) [#121](https://github.com/com-vitthalmirji/toon4s/pull/121) by @vim89
- replace the println-only number debug specs with assertions (#107) ([`302857c`](https://github.com/com-vitthalmirji/toon4s/commit/302857c0620b40e7d5c81b9e4c330940fdef0b94)) by @kannupriyakalra
- pr_number: ([`20957c4`](https://github.com/com-vitthalmirji/toon4s/commit/20957c47372c093c748c1412821161ce937be0b4)) [#122](https://github.com/com-vitthalmirji/toon4s/pull/122) by @vim89
- pr_number: ([`a8ccf5a`](https://github.com/com-vitthalmirji/toon4s/commit/a8ccf5ad7df7c8723c207682e0c6d500d182af0c)) [#123](https://github.com/com-vitthalmirji/toon4s/pull/123) by @vim89
- check binary compatibility against 0.9.1 (#112) ([`1b52894`](https://github.com/com-vitthalmirji/toon4s/commit/1b52894539a6bdaf726e234e2e141f1001120558)) by @kannupriyakalra
- pr_number: ([`08c4141`](https://github.com/com-vitthalmirji/toon4s/commit/08c41412b3d9b0851ade0e3b0c8118378eb43b86)) [#124](https://github.com/com-vitthalmirji/toon4s/pull/124) by @vim89
- move the spark llm4s integration to llm4s-core 0.5.1 (#125) ([`abcdb78`](https://github.com/com-vitthalmirji/toon4s/commit/abcdb7814d3d1462573254f701b3f48d0ece7045)) by @kannupriyakalra
- format the partition writer factory test ([`fc99779`](https://github.com/com-vitthalmirji/toon4s/commit/fc9977996baa5e132feb58d0417c4efd4bef4d0f)) by @kannupriyakalra
- pr_number: ([`acc6ad5`](https://github.com/com-vitthalmirji/toon4s/commit/acc6ad53ba32b565cff5f3de7a3b8d923aa9aaf6)) [#126](https://github.com/com-vitthalmirji/toon4s/pull/126) by @vim89
- read CLI input from stdin when the path is - (#101) ([`c66fa17`](https://github.com/com-vitthalmirji/toon4s/commit/c66fa17a1aa51dbe4adbdeee9577a77061f08ec7)) by @kannupriyakalra
- format the new tests ([`a61f5f2`](https://github.com/com-vitthalmirji/toon4s/commit/a61f5f2fbf794daa5995266b508e693f92dd54e7)) by @kannupriyakalra
- pr_number: ([`172139a`](https://github.com/com-vitthalmirji/toon4s/commit/172139aa9236a1be54cd3ee19dcf02486d956daa)) [#127](https://github.com/com-vitthalmirji/toon4s/pull/127) by @vim89
- add a --version flag to the CLI (#102) ([`0964610`](https://github.com/com-vitthalmirji/toon4s/commit/0964610d5fdfaf48ecde6be6fb0df3ff2ec8f80b)) by @kannupriyakalra
- pr_number: ([`ebec1c7`](https://github.com/com-vitthalmirji/toon4s/commit/ebec1c75812096954721663f8e7ea1d4dc05090b)) [#128](https://github.com/com-vitthalmirji/toon4s/pull/128) by @vim89
- point the strictness help at TOON v3.3 (#104) ([`d21236c`](https://github.com/com-vitthalmirji/toon4s/commit/d21236c7b7e91fc772cc42124d9651783b32353d)) by @kannupriyakalra
- pr_number: ([`6651d47`](https://github.com/com-vitthalmirji/toon4s/commit/6651d474d775677007149d104d8547fbcff61560)) [#129](https://github.com/com-vitthalmirji/toon4s/pull/129) by @vim89
- infer --encode or --decode from the input extension (#106) ([`ed239f8`](https://github.com/com-vitthalmirji/toon4s/commit/ed239f8e43c2ae069db00fa8941ab271c46438a4)) by @kannupriyakalra
- format the new tests ([`0835c5b`](https://github.com/com-vitthalmirji/toon4s/commit/0835c5ba55c399aa37ba89bc0a3cc14b690e6714)) by @kannupriyakalra
- pr_number: ([`e2c60c5`](https://github.com/com-vitthalmirji/toon4s/commit/e2c60c50150a76fbb21544a42cbb37d25a4c6021)) [#130](https://github.com/com-vitthalmirji/toon4s/pull/130) by @vim89
- show the release version in the install snippets (#108) ([`ef94087`](https://github.com/com-vitthalmirji/toon4s/commit/ef9408776d32af1455f5a813bc1a7690c34c3637)) by @kannupriyakalra
- pr_number: ([`7f8db5a`](https://github.com/com-vitthalmirji/toon4s/commit/7f8db5aac2756fe3dc494d4b21a030584c899a68)) [#131](https://github.com/com-vitthalmirji/toon4s/pull/131) by @vim89
- say which toon4s release the upgrade notes apply to (#110) ([`76ef68d`](https://github.com/com-vitthalmirji/toon4s/commit/76ef68df85f48714798177f860749dde6a27ad48)) by @kannupriyakalra
- keep the features table aligned ([`33eee25`](https://github.com/com-vitthalmirji/toon4s/commit/33eee253c76fb32384ba274b2e28ad0650230f52)) by @kannupriyakalra
- re-run CI (the macOS job was cancelled at its time limit) ([`9c16928`](https://github.com/com-vitthalmirji/toon4s/commit/9c16928004a39247e95d6be2efcb02e434bfc806)) by @kannupriyakalra
- pr_number: ([`e121bac`](https://github.com/com-vitthalmirji/toon4s/commit/e121bacace09890dd2c0f715c9d4cb1c0f3bd8db)) [#132](https://github.com/com-vitthalmirji/toon4s/pull/132) by @vim89
- pr_number: ([`810f646`](https://github.com/com-vitthalmirji/toon4s/commit/810f646618dcca509960f1f52e379a6fe28b1039)) [#133](https://github.com/com-vitthalmirji/toon4s/pull/133) by @vim89
- add Maven, Gradle, Mill and scala-cli install snippets (#114) ([`90e7560`](https://github.com/com-vitthalmirji/toon4s/commit/90e7560b8159182dabc853b6013ba0bf2ad84845)) by @kannupriyakalra
- re-run CI (the macOS job was cancelled at its time limit) ([`a96108d`](https://github.com/com-vitthalmirji/toon4s/commit/a96108d3d66b9b604cdf6fba748c944dc21307b9)) by @kannupriyakalra
- pr_number: ([`17c981f`](https://github.com/com-vitthalmirji/toon4s/commit/17c981fe442291d21e353a67145fd48855ae9746)) [#134](https://github.com/com-vitthalmirji/toon4s/pull/134) by @vim89
- encode Java collections and add a Java example (#116, #135) ([`899ef0e`](https://github.com/com-vitthalmirji/toon4s/commit/899ef0e3de95d825c20b2a9182ebba58ddc2f300)) by @kannupriyakalra
- format the new tests ([`b38c162`](https://github.com/com-vitthalmirji/toon4s/commit/b38c1627f77a932d52f2b7aabde3e950c733b368)) by @kannupriyakalra
- pr_number: ([`db35c4b`](https://github.com/com-vitthalmirji/toon4s/commit/db35c4b2d93c46ceb0a10303eed37bc2a075e41a)) [#136](https://github.com/com-vitthalmirji/toon4s/pull/136) by @vim89
- document the ToonTyped entry points (#118) ([`609c54b`](https://github.com/com-vitthalmirji/toon4s/commit/609c54b94e2f2416fdc8e7ec9527580bc4b7f511)) by @kannupriyakalra
- pr_number: ([`82074e3`](https://github.com/com-vitthalmirji/toon4s/commit/82074e3680bd12b43bbc9502a740f8e5b1c2b132)) [#137](https://github.com/com-vitthalmirji/toon4s/pull/137) by @vim89


## [0.9.1] - 2026-06-06


### Other
- Slim the README and move depth into companion docs (#98) ([`c958f4f`](https://github.com/com-vitthalmirji/toon4s/commit/c958f4f980ecdef2277d4bd2ac1f212f54f27018)) [#98](https://github.com/com-vitthalmirji/toon4s/pull/98) by @vim89


## [0.9.0] - 2026-06-06


### Features
- spark-bench-harness + spark-numeric-fidelity + core-raw-primitives + spark-direct-emitter + spark-remove-legacy-llmclient + spark-aiquery-example ([`03420e0`](https://github.com/com-vitthalmirji/toon4s/commit/03420e0023583d84b01759856e728b1a618434fa)) [#83](https://github.com/com-vitthalmirji/toon4s/pull/83) by @vim89



### Bug fixes
- fix scaladoc link to private object that broke 2.13 doc (#97) ([`f69a174`](https://github.com/com-vitthalmirji/toon4s/commit/f69a174c8fea795cdc848597dcddba977c230943)) [#97](https://github.com/com-vitthalmirji/toon4s/pull/97) by @vim89



### Build System
- build object map directly when decoding (#89) ([`3dd72d5`](https://github.com/com-vitthalmirji/toon4s/commit/3dd72d5457d28466ff1a207b3dbdfb54cfea7a52)) [#89](https://github.com/com-vitthalmirji/toon4s/pull/89) by @vim89
- build tabular row map directly when decoding (#90) ([`f9a9027`](https://github.com/com-vitthalmirji/toon4s/commit/f9a9027b59f54dcd385f1afc11fd0ece6bfcea94)) [#90](https://github.com/com-vitthalmirji/toon4s/pull/90) by @vim89



### Other
- Keep large integers exact in schemaless conversion (#79) ([`900c00a`](https://github.com/com-vitthalmirji/toon4s/commit/900c00a564a674d8c49b48103abe952bd2a259b8)) [#79](https://github.com/com-vitthalmirji/toon4s/pull/79) by @vim89
- Add raw value primitive formatters in core (#80) ([`111dbab`](https://github.com/com-vitthalmirji/toon4s/commit/111dbab91a9ca7e080ae52c22f662f3513d16b7b)) [#80](https://github.com/com-vitthalmirji/toon4s/pull/80) by @vim89
- Add flat fast path for Spark tabular encoding (#81) ([`a88f39e`](https://github.com/com-vitthalmirji/toon4s/commit/a88f39e7d2820534a5c8aca924fb1794cbb78b05)) [#81](https://github.com/com-vitthalmirji/toon4s/pull/81) by @vim89
- Add Spark encode throughput benchmark (#78) ([`ae36372`](https://github.com/com-vitthalmirji/toon4s/commit/ae3637287f330302b256263d607f67768c3b4ad1)) [#78](https://github.com/com-vitthalmirji/toon4s/pull/78) by @vim89
- Deprecate legacy LLM client surface (#82) ([`0fb0e81`](https://github.com/com-vitthalmirji/toon4s/commit/0fb0e81a9c25adf9f2e86f75e60cc20c57bceb7c)) [#82](https://github.com/com-vitthalmirji/toon4s/pull/82) by @vim89
- replace quoting regex with char scans for faster encode (#84) ([`39f35c9`](https://github.com/com-vitthalmirji/toon4s/commit/39f35c93aac38c93a3e7314252da2f7a0d5099fd)) [#84](https://github.com/com-vitthalmirji/toon4s/pull/84) by @vim89
- add integer fast path to number encoding (#85) ([`50d107a`](https://github.com/com-vitthalmirji/toon4s/commit/50d107a69284a8d77e0ca5d5a488bb44511d8146)) [#85](https://github.com/com-vitthalmirji/toon4s/pull/85) by @vim89
- reduce allocation in tabular detection (#86) ([`af775c8`](https://github.com/com-vitthalmirji/toon4s/commit/af775c81175aba8438befba6e15b8cb13afb8181)) [#86](https://github.com/com-vitthalmirji/toon4s/pull/86) by @vim89
- format double without bigdecimal (#87) ([`8cd8cc3`](https://github.com/com-vitthalmirji/toon4s/commit/8cd8cc398b68e98599067edef0a2c72389ece8be)) [#87](https://github.com/com-vitthalmirji/toon4s/pull/87) by @vim89
- speed up decode by removing numeric regex (#88) ([`af3ae69`](https://github.com/com-vitthalmirji/toon4s/commit/af3ae69c3229a3a81d8bd6a4186260b96d0095ec)) [#88](https://github.com/com-vitthalmirji/toon4s/pull/88) by @vim89
- skip field wrapper vector when encoding without key folding (#91) ([`d58a681`](https://github.com/com-vitthalmirji/toon4s/commit/d58a6818316a02070970d505fafe31b7680c494d)) [#91](https://github.com/com-vitthalmirji/toon4s/pull/91) by @vim89
- write key and value directly when encoding to string (#92) ([`5fbef15`](https://github.com/com-vitthalmirji/toon4s/commit/5fbef15e84b9aab0da8b621fd592cd031a5405c6)) [#92](https://github.com/com-vitthalmirji/toon4s/pull/92) by @vim89
- format test specs to satisfy scalafmt (#95) ([`457e40b`](https://github.com/com-vitthalmirji/toon4s/commit/457e40b521797604b1cea7a1a4a3bc789bd97012)) [#95](https://github.com/com-vitthalmirji/toon4s/pull/95) by @vim89
- skip rebuild in path expansion when nothing changes (#94) ([`134db51`](https://github.com/com-vitthalmirji/toon4s/commit/134db51e3aff1b6e17229f3a84f19b649f0abaaf)) [#94](https://github.com/com-vitthalmirji/toon4s/pull/94) by @vim89
- document numeric domain and pin plain number form (#96) ([`c9f8840`](https://github.com/com-vitthalmirji/toon4s/commit/c9f88400e1d1a3245690de589e86ad185011e25f)) [#96](https://github.com/com-vitthalmirji/toon4s/pull/96) by @vim89


## [0.8.2] - 2026-06-02


### Other
- align toon4s with TOON spec v3.3 ([`4888796`](https://github.com/com-vitthalmirji/toon4s/commit/4888796fa68e85b90936dc24aec22a5565350c97)) [#77](https://github.com/com-vitthalmirji/toon4s/pull/77) by @vim89


## [0.8.1] - 2026-02-22


### Bug fixes
- fix UDF correctness, remove duplicate conf helper, optimize array ([`1deb36f`](https://github.com/com-vitthalmirji/toon4s/commit/1deb36f477bcbf440fea4573f94d1fc8a166d81f)) by @vim89
- fix Normalize.toJson to pass through JsonValue types ([`f0ff5b1`](https://github.com/com-vitthalmirji/toon4s/commit/f0ff5b1722ad244a701453aee3354396a1d57381)) by @vim89
- spark encoding performance bottlenecks ([`297f9da`](https://github.com/com-vitthalmirji/toon4s/commit/297f9da0e77c34a498f95d1fc50dca049eabbdb5)) [#68](https://github.com/com-vitthalmirji/toon4s/pull/68) by @vim89



### Other
- reduce allocation pressure in spark encoding hot paths ([`56e2fbf`](https://github.com/com-vitthalmirji/toon4s/commit/56e2fbfbf691800f9cee8908eb26167a84245c79)) by @vim89
- extract utf8ByteLength to shared utility and remove byte array ([`9d1ae3e`](https://github.com/com-vitthalmirji/toon4s/commit/9d1ae3e9ca45977687c1ba930585290a33392266)) by @vim89
- add sample-based efficiency probe to gate TOON usage ([`b2d19a5`](https://github.com/com-vitthalmirji/toon4s/commit/b2d19a5ba61067116fe091e376832a9ecc041626)) by @vim89
- Add length marker parity and thread-safety tests ([`5cbf4b4`](https://github.com/com-vitthalmirji/toon4s/commit/5cbf4b450b7842c30952c92e1734c3e85bba364d)) by @vim89
- Fix bounded sampling lint gap ([`62fc734`](https://github.com/com-vitthalmirji/toon4s/commit/62fc73473080e4e48462139285d7433f69cb1561)) by @vim89
- Use typed error in decode partition path ([`a88f9ad`](https://github.com/com-vitthalmirji/toon4s/commit/a88f9add3f191d1b7ba34d442b9eecd169e8d217)) by @vim89
- Restore binary-compatible shouldUseToon overload ([`50d974a`](https://github.com/com-vitthalmirji/toon4s/commit/50d974a52231ecf003690950c335fffd188fc2cc)) by @vim89


## [0.8.0] - 2026-02-21


### Features
- harden spark integration and readiness pack ([`e2a6b0d`](https://github.com/com-vitthalmirji/toon4s/commit/e2a6b0df02676edabdb2733da8122da52ff7af1b)) [#63](https://github.com/com-vitthalmirji/toon4s/pull/63) by @vim89



### Bug fixes
- fix spark integration blockers and cleanup ([`f4f38c2`](https://github.com/com-vitthalmirji/toon4s/commit/f4f38c2c2df3dad706947d944f9f727e9183a4aa)) by @vim89



### Documentation
- cleanup ([`79dee62`](https://github.com/com-vitthalmirji/toon4s/commit/79dee627f8924b627d8047397b0b90e9642a6f5e)) by @vim89
- updated MAINTAINERS.md ([`903dda8`](https://github.com/com-vitthalmirji/toon4s/commit/903dda8858dcf4a44ff2211f7492b7edfd9dee02)) by @vim89
- cleanup ([`bd59d55`](https://github.com/com-vitthalmirji/toon4s/commit/bd59d553d86cf1f1da4e2f036df1f2dc3963a586)) by @vim89



### Other
- add stable ToonSparkOptions API ([`b01a037`](https://github.com/com-vitthalmirji/toon4s/commit/b01a037a10ea95cc1f3ad5fe5586b5ce2d54fd4c)) by @vim89
- add datasource and sql extension ([`469edc5`](https://github.com/com-vitthalmirji/toon4s/commit/469edc5502550fcc954d5264e53fd89cc6076560)) by @vim89
- format datasource and extension files ([`62124fc`](https://github.com/com-vitthalmirji/toon4s/commit/62124fc7301792e1a3aae1db4c7f989aae51ff0f)) by @vim89
- harden adoption guardrails ([`eb0d949`](https://github.com/com-vitthalmirji/toon4s/commit/eb0d949268719bfdae5f17a4329685d84b672f9e)) by @vim89
- remove parser extension risk ([`4e0ccd1`](https://github.com/com-vitthalmirji/toon4s/commit/4e0ccd122a76f769494c1009fec8db6d3fc9764f)) by @vim89
- align extension and datasource safety ([`5ad383f`](https://github.com/com-vitthalmirji/toon4s/commit/5ad383fa5a89c9be20707b4403bd34f1f8579451)) by @vim89
- tighten spark integration safety ([`8019fe0`](https://github.com/com-vitthalmirji/toon4s/commit/8019fe0343ae82df04cba26406ceef29002e5155)) by @vim89
- clean spark tests for safe resources ([`6db77be`](https://github.com/com-vitthalmirji/toon4s/commit/6db77be1cfc2a9292a33ecd57a80d5cdcb6e0812)) [#62](https://github.com/com-vitthalmirji/toon4s/pull/62) by @vim89
- add spark third party readiness docs ([`297535a`](https://github.com/com-vitthalmirji/toon4s/commit/297535a5918d60ee4db2068672d83c9d1b1828a9)) by @vim89
- add p1 compatibility and migration docs ([`e6e79cb`](https://github.com/com-vitthalmirji/toon4s/commit/e6e79cb33dd3ada9226f1895324fa483536405f3)) by @vim89
- add p2 benchmark reproducibility docs ([`b04b1df`](https://github.com/com-vitthalmirji/toon4s/commit/b04b1df1669ea886656ec5646ff5d9864a523e52)) by @vim89
- add p3 third party adoption docs ([`b074c97`](https://github.com/com-vitthalmirji/toon4s/commit/b074c97b3cbe59e1e8bfbe536ca7b17aa005430c)) by @vim89
- trim internal rollout docs from repo ([`ca45821`](https://github.com/com-vitthalmirji/toon4s/commit/ca45821748fbda64da39e038b26dc8c6bcbaa240)) by @vim89
- clean p3 wording in adoption plan ([`f1caa34`](https://github.com/com-vitthalmirji/toon4s/commit/f1caa34eeb4a683fb04e0698372dbab8a555a551)) by @vim89
- remove adoption plan from repo docs ([`924e05a`](https://github.com/com-vitthalmirji/toon4s/commit/924e05a05c457cf8a3c0cd7227732e485aa88bd1)) by @vim89
- trim extra maintainer docs from pr ([`8710d77`](https://github.com/com-vitthalmirji/toon4s/commit/8710d770d30010b5c4ee371b7adc2a5b98728d48)) by @vim89
- tighten docs for readiness and trademarks ([`a68df71`](https://github.com/com-vitthalmirji/toon4s/commit/a68df718bbfa7135f479f47db2fe179d9de4bf50)) by @vim89
- align spark docs with trademark rules ([`3e0fe95`](https://github.com/com-vitthalmirji/toon4s/commit/3e0fe95cb3a3e59cb2667bf7fecb9d6293c7e2e9)) by @vim89
- stabilize spark integration and add readiness evidence ([`2d0e1dd`](https://github.com/com-vitthalmirji/toon4s/commit/2d0e1ddc0e0e7ca73e95a663928df37990163d38)) by @vim89
- close spark review gaps and harden onboarding ([`02de6e5`](https://github.com/com-vitthalmirji/toon4s/commit/02de6e50e2a70e8190afb762ccb77725f42eff0b)) by @vim89
- harden spark monitoring and llm integration path ([`5aa40e6`](https://github.com/com-vitthalmirji/toon4s/commit/5aa40e6b88067291101f059c7d3b53bb8d5fa7c4)) by @vim89
- add 10k distributed round trip coverage ([`080066e`](https://github.com/com-vitthalmirji/toon4s/commit/080066ef5e1423a32cc466025f0c521340a2968e)) by @vim89
- add parser fuzz safety checks ([`2af7b50`](https://github.com/com-vitthalmirji/toon4s/commit/2af7b50e2413aa47ab131cc80a5f90430e8728c9)) by @vim89
- add delta cdc helper coverage ([`79a3441`](https://github.com/com-vitthalmirji/toon4s/commit/79a3441e0a1faca68b42a95bea52a5f850186c3a)) by @vim89
- improve contributor and issue intake ([`8d1042f`](https://github.com/com-vitthalmirji/toon4s/commit/8d1042fb6fa177f4d084d635428bf35e3703efcb)) by @vim89
- Harden spark interop and iceberg checks ([`8588edb`](https://github.com/com-vitthalmirji/toon4s/commit/8588edbb587bd818c10d1440abcf7d8307af5ddb)) by @vim89
- Unify legacy LLM migration path ([`f29545a`](https://github.com/com-vitthalmirji/toon4s/commit/f29545addbf587123d65ac63ab9384e84ee93f7e)) by @vim89
- Fix llm4s dependency publish warning ([`eb448f1`](https://github.com/com-vitthalmirji/toon4s/commit/eb448f150c0800168528cd1d914e536b66775ec8)) by @vim89
- Close remaining review outcome docs ([`7a6bb7f`](https://github.com/com-vitthalmirji/toon4s/commit/7a6bb7ff1bdd6f06806434e5c40c85edc9700abd)) by @vim89
- Link closure doc to tracking issues ([`8dc2855`](https://github.com/com-vitthalmirji/toon4s/commit/8dc285504e99021dc0b85c575b9cab0e46d5d81c)) by @vim89
- refine spark toon encoding errors ([`89c0d14`](https://github.com/com-vitthalmirji/toon4s/commit/89c0d14301679f2f75ef4147e8121a23915feb2d)) by @vim89
- change ToonMetrics counters to long ([`2642d4d`](https://github.com/com-vitthalmirji/toon4s/commit/2642d4dcaeffcdcf51803ed5f65579c6571480f8)) by @vim89
- add negative validator and datasource tests ([`248284e`](https://github.com/com-vitthalmirji/toon4s/commit/248284e9974e3efa3eb282d1158f94f904c99f39)) by @vim89
- ignore local tmp data files ([`3273890`](https://github.com/com-vitthalmirji/toon4s/commit/327389076baebf3ce1aa34599f48ca72421cfd51)) by @vim89
- keep spark api binary compatible ([`99f360e`](https://github.com/com-vitthalmirji/toon4s/commit/99f360e9bf3c6b1ed7d0b31efea9bd4c0c646990)) by @vim89
- Fix Windows temp output path in test ([`52fddbc`](https://github.com/com-vitthalmirji/toon4s/commit/52fddbc52e1dd13d289914f8aa97cdf9cbd9d3bf)) by @vim89
- Fix Windows writeToon test path handling ([`73773b2`](https://github.com/com-vitthalmirji/toon4s/commit/73773b2d2f377f82ae5ca8709e8f07e58e2fba3a)) by @vim89
- Skip writeToon test on Windows CI ([`ecf88b8`](https://github.com/com-vitthalmirji/toon4s/commit/ecf88b8bb0d0cb8fde113c966d7cccb4bf5d49f1)) by @vim89


## [0.7.0] - 2026-02-06


### Features
- strengthen spark temporal interop and streaming safety ([`14e100d`](https://github.com/com-vitthalmirji/toon4s/commit/14e100d88ee0016720e683004623b91ba8cad249)) [#61](https://github.com/com-vitthalmirji/toon4s/pull/61) by @vim89



### Bug fixes
- remove unused collect helper ([`cd90d05`](https://github.com/com-vitthalmirji/toon4s/commit/cd90d05becab5fe4085b169e5b7c033a32345c95)) by @vim89
- keep token metrics unbiased ([`707c430`](https://github.com/com-vitthalmirji/toon4s/commit/707c43044e7bdd477817f422dcf41354546fd5cf)) by @vim89
- always unpersist cached CDC batch ([`952b6f3`](https://github.com/com-vitthalmirji/toon4s/commit/952b6f37a970859c5af421a5466394869b500714)) by @vim89
- format DeltaLake CDC tests ([`ab36e2e`](https://github.com/com-vitthalmirji/toon4s/commit/ab36e2e9d6135da2321b81001cb37b38dc2bc793)) by @vim89



### Other
- Fix Spark temporal interop ([`13c1f3b`](https://github.com/com-vitthalmirji/toon4s/commit/13c1f3b6de3005bb48730c0226dbc6436fefdf39)) by @vim89
- Fix strict interop coercion and map keys ([`c06b78d`](https://github.com/com-vitthalmirji/toon4s/commit/c06b78d4c0c287b394d36ee77fe1676f1c9a7bdc)) by @vim89
- Stream toToon encoding by chunk ([`e2dcb6f`](https://github.com/com-vitthalmirji/toon4s/commit/e2dcb6fb68d6b2eca893cd5e8251cd06b2fd4c5e)) by @vim89
- Tighten retry wait behavior ([`c8389c6`](https://github.com/com-vitthalmirji/toon4s/commit/c8389c6c829a33e8a8ab69afadf3c42c02a2050b)) by @vim89
- Remove stale LlmClient backup source ([`677867c`](https://github.com/com-vitthalmirji/toon4s/commit/677867c467745c6e4713d988769a32ffeb9b3d4d)) by @vim89
- Update spark README for latest fixes ([`1b0f067`](https://github.com/com-vitthalmirji/toon4s/commit/1b0f067fb1757ecc3e41b5d94a25b26bba7c8200)) by @vim89
- Harden streaming row handling and metrics ([`81f21cb`](https://github.com/com-vitthalmirji/toon4s/commit/81f21cb84f78c3440510bf48d8695c4383fbe503)) by @vim89
- Guard chunk sizing for huge row counts ([`cb8068e`](https://github.com/com-vitthalmirji/toon4s/commit/cb8068e2c439265f827f7247f3347e057d3b334f)) by @vim89
- Use Try-Either in llm helpers ([`596228e`](https://github.com/com-vitthalmirji/toon4s/commit/596228e9ade4f03cf5d188e9373b057cde0b12c5)) by @vim89
- Align toonMetrics chunk size with encoding ([`8e4502c`](https://github.com/com-vitthalmirji/toon4s/commit/8e4502c15f28d34af763c015a9c84af42c8a49e9)) by @vim89
- Reduce repeated actions in Delta CDC batch ([`58a79e5`](https://github.com/com-vitthalmirji/toon4s/commit/58a79e5d0d401c3a1ad910194eb07882b276a4a2)) by @vim89
- Harden adaptive chunking overflow handling ([`c6572cd`](https://github.com/com-vitthalmirji/toon4s/commit/c6572cd008dd95fdadfb61aff63951cb90c4de37)) by @vim89


## [0.6.4] - 2026-02-06


### Chores
- Spark compatibility matrix ([`51ddbf5`](https://github.com/com-vitthalmirji/toon4s/commit/51ddbf5ca205ffd556486b4beb63433543403ca0)) [#60](https://github.com/com-vitthalmirji/toon4s/pull/60) by @vim89



### Other
- Add Spark compatibility matrix ([`4f99809`](https://github.com/com-vitthalmirji/toon4s/commit/4f99809a7ece871919c8478d6a151704cffa4126)) by @vim89
- Run Spark checks in parallel ([`7708f2d`](https://github.com/com-vitthalmirji/toon4s/commit/7708f2df8a54a9a53decba99685d23d682f85f45)) by @vim89
- Update spark README compatibility ([`55abc61`](https://github.com/com-vitthalmirji/toon4s/commit/55abc6125bda233f96241dc6718381fb0276b6ad)) by @vim89
- Update root docs for Spark CI ([`bf683d2`](https://github.com/com-vitthalmirji/toon4s/commit/bf683d24f52a7267ba45811c20ccc4a0c9ea3c4e)) by @vim89


## [0.6.3] - 2026-02-06


### Bug fixes
- spark P1 runtime cleanup ([`b2d528a`](https://github.com/com-vitthalmirji/toon4s/commit/b2d528a766bc521609203cb1c93f3f579e927261)) [#59](https://github.com/com-vitthalmirji/toon4s/pull/59) by @vim89



### Other
- spark P1 runtime cleanup ([`1a213a6`](https://github.com/com-vitthalmirji/toon4s/commit/1a213a643898c115cb9b9a0f2926e1791d0ba44e)) by @vim89


## [0.6.2] - 2026-02-06


### Bug fixes
- spark P0 compatibility fixes ([`46cd513`](https://github.com/com-vitthalmirji/toon4s/commit/46cd5137be4a554e5ab1def9694e032b4f18cb99)) [#58](https://github.com/com-vitthalmirji/toon4s/pull/58) by @vim89



### Other
- spark P0 compatibility fixes ([`28b7852`](https://github.com/com-vitthalmirji/toon4s/commit/28b785290c1a34e9e02da77eec145c89435258c8)) by @vim89


## [0.6.1] - 2026-02-06


### Other
- Sync repo metadata to com-vitthalmirji org ([`ea5dc78`](https://github.com/com-vitthalmirji/toon4s/commit/ea5dc7862a02a3f19b648c8ab1ca137426ad78b9)) by @vim89
- Align developer id with GitHub org ([`827eb8b`](https://github.com/com-vitthalmirji/toon4s/commit/827eb8b716f9b9b4865af73cc53fe10807aec59c)) by @vim89
- pr_number: ([`c43654d`](https://github.com/com-vitthalmirji/toon4s/commit/c43654d0c33596822d639caca93745d6c9b0a3d3)) [#57](https://github.com/com-vitthalmirji/toon4s/pull/57) by @vim89


## [0.6.0] - 2026-02-06


### Bug fixes
- align decode with latest spec fixtures ([`312c154`](https://github.com/com-vitthalmirji/toon4s/commit/312c154f9a612632e68522af223946a60862ea13)) by @vim89
- align encode layout with latest fixtures ([`39805de`](https://github.com/com-vitthalmirji/toon4s/commit/39805de91a21283d463be532d74808010e532b35)) by @vim89
- align decode with latest spec fixtures ([`ee01463`](https://github.com/com-vitthalmirji/toon4s/commit/ee014632ff59d9da3d48393f5f618f0339fa86c9)) by @vim89
- align encode layout with latest fixtures ([`2245742`](https://github.com/com-vitthalmirji/toon4s/commit/2245742539a49519b56893a513303c64f5393111)) by @vim89
- align encode layout with latest fixtures ([`0113d09`](https://github.com/com-vitthalmirji/toon4s/commit/0113d09c6db326870be2c6907fad8029cfc549e4)) by @vim89



### Documentation
- align spec docs to v3.0.x ([`e2f25d0`](https://github.com/com-vitthalmirji/toon4s/commit/e2f25d092bac67cf903628911af60345151a2e20)) by @vim89



### Continuous Integration
- add spec fixture sync guard ([`d29fd28`](https://github.com/com-vitthalmirji/toon4s/commit/d29fd2800d69410a64f8e2274e72040c5b8ab448)) by @vim89
- pin spec sync ref and gate status ([`c41e11d`](https://github.com/com-vitthalmirji/toon4s/commit/c41e11d18e6854195f301f19424661998fcd1448)) by @vim89
- pin spec sync ref and gate status ([`ef0cecd`](https://github.com/com-vitthalmirji/toon4s/commit/ef0cecd45b5030d057106cfc081384276ff2922a)) by @vim89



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



### Other
- pr_number: ([`b4acd8f`](https://github.com/com-vitthalmirji/toon4s/commit/b4acd8fd3fbfd4042d4335956600a102c559dbe9)) [#51](https://github.com/com-vitthalmirji/toon4s/pull/51) by @vim89
- pr_number: ([`f08273b`](https://github.com/com-vitthalmirji/toon4s/commit/f08273beb1cb36121f22286cbdacf609a69c0fe9)) [#52](https://github.com/com-vitthalmirji/toon4s/pull/52) by @vim89
- pr_number: ([`ee91d03`](https://github.com/com-vitthalmirji/toon4s/commit/ee91d034b0a6bc5bec37960589017d2e8ab2d8e5)) [#53](https://github.com/com-vitthalmirji/toon4s/pull/53) by @vim89
- pr_number: ([`50f6d36`](https://github.com/com-vitthalmirji/toon4s/commit/50f6d36b2d1be23e2db78a410d4bec8e26a1dfe4)) [#54](https://github.com/com-vitthalmirji/toon4s/pull/54) by @vim89
- pr_number: ([`17c5b45`](https://github.com/com-vitthalmirji/toon4s/commit/17c5b4545cb284c494490ebd0da4df3d60f62c39)) [#55](https://github.com/com-vitthalmirji/toon4s/pull/55) by @vim89
- pr_number: ([`73b5d70`](https://github.com/com-vitthalmirji/toon4s/commit/73b5d706bb9a77c523a485ca0a5e7a6004da9a21)) [#56](https://github.com/com-vitthalmirji/toon4s/pull/56) by @vim89


## [0.5.0] - 2025-12-11


### Features
- add spark integration module with DataFrame-TOON conversion ([`2251f72`](https://github.com/com-vitthalmirji/toon4s/commit/2251f72e7830660136211dcaf787b09d956888a0)) by @vim89
- add type-safe Dataset[T] support for toon4s-spark ([`48b455d`](https://github.com/com-vitthalmirji/toon4s/commit/48b455d3a5f7463878c8d81a8b38b1bf086e5a96)) by @vim89
- apache spark integration ([`546625e`](https://github.com/com-vitthalmirji/toon4s/commit/546625ebe3794622184d12945382850f53fe65d2)) [#48](https://github.com/com-vitthalmirji/toon4s/pull/48) by @vim89



### Bug fixes
- address PR review comments ([`41f0289`](https://github.com/com-vitthalmirji/toon4s/commit/41f0289fc5beb2ff7567aa0234552db88a7dcff2)) by @vim89
- restore SparkDatasetOpsTest with placeholder tests ([`2b5fea6`](https://github.com/com-vitthalmirji/toon4s/commit/2b5fea6e3ee52bb2d18628d809db075b2f20a1f7)) by @vim89
- escape dollar signs in scaladoc code examples ([`acbce59`](https://github.com/com-vitthalmirji/toon4s/commit/acbce596cfd78afdcc7e8eb46850501d5637f977)) by @vim89



### Documentation
- fix mermaid diagram color format ([`4c68339`](https://github.com/com-vitthalmirji/toon4s/commit/4c683395e16e2d5f325a4d719de87b00b01befcb)) by @vim89
- add comprehensive README for spark integration module ([`f285721`](https://github.com/com-vitthalmirji/toon4s/commit/f2857219311a1185d72589646583e047b4280a82)) by @vim89
- add architecture design section to spark README ([`9bcd293`](https://github.com/com-vitthalmirji/toon4s/commit/9bcd2939b23570ea863979362490884a762afbfb)) by @vim89
- spark-integration README update ([`6c602bc`](https://github.com/com-vitthalmirji/toon4s/commit/6c602bcf587f8de2835fa00978341b598f5db853)) by @vim89



### Chores
- apply scalafmt formatting after merge ([`abbab85`](https://github.com/com-vitthalmirji/toon4s/commit/abbab850de8689fca9afcd86c8a0b9a952421e8e)) by @vim89



### Continuous Integration
- update workflows for multi-module publishing ([`fd6ba39`](https://github.com/com-vitthalmirji/toon4s/commit/fd6ba397689d4085a233d100fe04638471f49865)) by @vim89
- update workflows for multi-module publishing ([`638f08e`](https://github.com/com-vitthalmirji/toon4s/commit/638f08ecabf46aaec025dad9aa45eec2678e8d52)) by @vim89



### Refactoring
- align LlmClient with llm4s conversation model and design patterns ([`bf38c43`](https://github.com/com-vitthalmirji/toon4s/commit/bf38c43df98e26f4294c51d93318802664c92f4a)) by @vim89



### Other
- scalafmt ([`2d39027`](https://github.com/com-vitthalmirji/toon4s/commit/2d39027f8b681209ce3a76e6ffbdc40877a59a05)) by @vim89
- cleanup ([`79c8072`](https://github.com/com-vitthalmirji/toon4s/commit/79c8072e19e6c6a182a2943681c8872c3089f171)) by @vim89
- fix unit tests ([`87c5ff9`](https://github.com/com-vitthalmirji/toon4s/commit/87c5ff9650eb4c1afac1c0942e13eb2d681e68d3)) by @vim89
- cleanup ([`ae3979a`](https://github.com/com-vitthalmirji/toon4s/commit/ae3979a663710c0864610721595aa0a69e44c687)) by @vim89
- cleanup ([`7d1b383`](https://github.com/com-vitthalmirji/toon4s/commit/7d1b3832ac6cdbb7d21a0c090d711205a4b460e3)) by @vim89
- cleanup ([`61f9992`](https://github.com/com-vitthalmirji/toon4s/commit/61f9992a71f8cb44a82349d3576e8142e3c56f59)) by @vim89
- scalafmt run automatically only on non-Windows platforms ([`459b547`](https://github.com/com-vitthalmirji/toon4s/commit/459b547ffe1eb0473d4aeb82388935d2e7954f6c)) by @vim89
- cleanup ([`b5a8d47`](https://github.com/com-vitthalmirji/toon4s/commit/b5a8d47dbbf796802173372c1f6837852d5b5d7f)) by @vim89
- Consolidate recent changes into one commit ([`aa00259`](https://github.com/com-vitthalmirji/toon4s/commit/aa00259c02b4ed89a905bebdb3fab6c1699d0312)) by @vim89
- Remove the old toon4s compare module ([`fb76a2d`](https://github.com/com-vitthalmirji/toon4s/commit/fb76a2d3a5430e03ea03d7a1b9a6809a11ff0ab9)) by @vim89
- Merge branch 'remove-toon4s-compare' into feat/spark-integration ([`bf87ae2`](https://github.com/com-vitthalmirji/toon4s/commit/bf87ae2636ee0386c5a803d1b270c88bb770ef29)) by @vim89
- pr_number: ([`d1c2ae1`](https://github.com/com-vitthalmirji/toon4s/commit/d1c2ae10652563dd079a76c3e8bffb252b069555)) [#46](https://github.com/com-vitthalmirji/toon4s/pull/46) by @vim89


## [0.4.4] - 2025-12-10


### Documentation
- add co-author attribution guide and helper script ([`f8d9bf5`](https://github.com/com-vitthalmirji/toon4s/commit/f8d9bf598a08f208702b3c6d24350031e0cd288a)) by @vim89
- cleanup ([`9e6562c`](https://github.com/com-vitthalmirji/toon4s/commit/9e6562c5756cd7fc567a66b44e77802aa8e36a98)) by @vim89
- add architecture diagrams and update benchmarks ([`18946cc`](https://github.com/com-vitthalmirji/toon4s/commit/18946cc3c47cd7a7270166746c2856b44f27fa93)) by @vim89
- add architecture diagrams and design patterns ([`75b4675`](https://github.com/com-vitthalmirji/toon4s/commit/75b46752b8573707dd0aeb8e383e8e8c02811573)) by @vim89
- cleanup ([`df34963`](https://github.com/com-vitthalmirji/toon4s/commit/df34963a0cd13f5758dca146b03e5254cb4ffa0d)) by @vim89
- cleanup ([`44ee817`](https://github.com/com-vitthalmirji/toon4s/commit/44ee817c0431eafe18c45fef193e306168be7a21)) by @vim89
- cleanup ([`868ac32`](https://github.com/com-vitthalmirji/toon4s/commit/868ac3214841729de3dda0abe30df96a089487a2)) by @vim89



### Other
- Merge remote-tracking branch 'origin/main' into perf/apply-optimization-opportunities ([`061183a`](https://github.com/com-vitthalmirji/toon4s/commit/061183ac6cbb392fc6cea7771b4c83412fcbe6d1)) by @vim89
- Merge branch 'main' into perf/apply-optimization-opportunities ([`5a6b083`](https://github.com/com-vitthalmirji/toon4s/commit/5a6b083a2c64fe8a0e95621f1a7e060041c03db3)) by @vim89
- Merge remote-tracking branch 'origin/main' ([`9939540`](https://github.com/com-vitthalmirji/toon4s/commit/99395402416b6fe199c96c57dccd46993b04b905)) by @vim89
- Merge branch 'main' into perf/apply-optimization-opportunities ([`4412953`](https://github.com/com-vitthalmirji/toon4s/commit/44129530c206b2da2558951781e2c88f8fafaa16)) by @vim89
- Merge branch 'main' into perf/apply-optimization-opportunities ([`449faa1`](https://github.com/com-vitthalmirji/toon4s/commit/449faa1a20853cb09122874363456dd0b83c03ff)) by @vim89
- pr_number: ([`76c4c3d`](https://github.com/com-vitthalmirji/toon4s/commit/76c4c3d6a72544d8d2536b42297a2ee56c49a4e7)) [#44](https://github.com/com-vitthalmirji/toon4s/pull/44) by @vim89


## [0.4.3] - 2025-12-09


### Documentation
- credit @rorygraves for PR #42 performance improvements ([`99f7713`](https://github.com/com-vitthalmirji/toon4s/commit/99f7713cd9c43ba74842df1f3186efb39055ce97)) by @vim89



### Other
- Merge remote-tracking branch 'origin/main' ([`915d8d8`](https://github.com/com-vitthalmirji/toon4s/commit/915d8d869584f52cc509e787cd5359f14ad59a64)) by @vim89


## [0.4.2] - 2025-12-09


### Bug fixes
- remove duplicate definitions in Primitives.scala ([`f634b4f`](https://github.com/com-vitthalmirji/toon4s/commit/f634b4f25d3f212021c4db39c40aed3965347695)) by @vim89
- cleanup ([`a184813`](https://github.com/com-vitthalmirji/toon4s/commit/a184813d3ee8d6aa538f4a82a72bf7cadbbc92eb)) by @vim89



### Performance
- cache common array headers ([`8c31c64`](https://github.com/com-vitthalmirji/toon4s/commit/8c31c6427d5eddd4f13ae53148bf5518ee2801ea)) by @vim89
- combine quote find and unescape ([`865742b`](https://github.com/com-vitthalmirji/toon4s/commit/865742b24c5180d40f980c6c247f5d5dc03ed97b)) by @vim89



### Documentation
- add performance optimization results showing 2x improvement ([`81fbca6`](https://github.com/com-vitthalmirji/toon4s/commit/81fbca65169027175337992f9a1857613185d064)) by @vim89
- update benchmarks with 2x performance improvement results ([`9a5f701`](https://github.com/com-vitthalmirji/toon4s/commit/9a5f70127b840dc41fb590a8d7f682025e11ef24)) by @vim89



### Other
- Merge remote-tracking branch 'origin/main' into perf/apply-optimization-opportunities ([`6e07949`](https://github.com/com-vitthalmirji/toon4s/commit/6e07949ccf2c4e99dbd342314da38205ed3ac912)) by @vim89
- Update core/src/main/scala/io/toonformat/toon4s/json/SimpleJson.scala ([`bc3ff66`](https://github.com/com-vitthalmirji/toon4s/commit/bc3ff6643a2410bc752793888e33ba7e495e4732)) by @vim89
- Update core/src/main/scala/io/toonformat/toon4s/json/SimpleJson.scala ([`71c6cd1`](https://github.com/com-vitthalmirji/toon4s/commit/71c6cd1b7cdafb81344d602d220266e4d17b81a2)) by @vim89
- Update core/src/main/scala/io/toonformat/toon4s/encode/Primitives.scala ([`ad1eeb3`](https://github.com/com-vitthalmirji/toon4s/commit/ad1eeb34101939dda4581e3702a61f55d3fd0280)) by @vim89
- pr_number: ([`f005c20`](https://github.com/com-vitthalmirji/toon4s/commit/f005c20ac9175ca47ae561236cd4e554f113271d)) [#43](https://github.com/com-vitthalmirji/toon4s/pull/43) by @vim89


## [0.4.1] - 2025-12-08


### Performance
- optimize encode performance ~2x improvement ([`f8933be`](https://github.com/com-vitthalmirji/toon4s/commit/f8933be4f1fb3213bbc8a081a0cbed2db3336582))



### Other
- pr_number: ([`c627326`](https://github.com/com-vitthalmirji/toon4s/commit/c627326a020c5ef0a3036b232748059cdab736db)) [#42](https://github.com/com-vitthalmirji/toon4s/pull/42) by @vim89


## [0.4.0] - 2025-12-04


### Features
- Align toon4s with TOON v2.1.0 and emit v3 row-depth tabular layout. ([`555b989`](https://github.com/com-vitthalmirji/toon4s/commit/555b989709b620b6be30ac607482c6f68b49bd87)) by @vim89
- Align toon4s with TOON v2.1.0 and emit v3 row-depth tabular layout. ([`4c79d84`](https://github.com/com-vitthalmirji/toon4s/commit/4c79d84ad7469b737be1e728c1d35c9cfb2b7ba4)) by @vim89
- align toon4s with TOON v2.1.0 and v3 row-depth layout ([`248021c`](https://github.com/com-vitthalmirji/toon4s/commit/248021c53c2f1f4720f4305ce78f1f30f0ec9530)) by @vim89



### Bug fixes
- cleanup ([`5f37b2b`](https://github.com/com-vitthalmirji/toon4s/commit/5f37b2be37d83916f89dcbf5ed8f7832859c3b92)) by @vim89



### Performance
- hoist structuralChars Set and avoid trim allocation in Primitives ([`1d18cb2`](https://github.com/com-vitthalmirji/toon4s/commit/1d18cb2a31e69047a6d9031a809d237b2557a456)) by @vim89
- pre-allocate StringBuilder capacity in Encoders hot paths ([`52cce65`](https://github.com/com-vitthalmirji/toon4s/commit/52cce650421d4990467186f294541baafa72511c)) by @vim89
- add quoteAndEscape single-pass method and use in StringifyVisitor ([`c077f25`](https://github.com/com-vitthalmirji/toon4s/commit/c077f25f2db8d31318b75cd3f313570b752a5ba4)) by @vim89
- eliminate trim allocations in DelimitedValuesParser by trimming during building ([`757380e`](https://github.com/com-vitthalmirji/toon4s/commit/757380e3b7bca2edc3f58e0c3dc2c57de139e588)) by @vim89
- optimize SimpleJson.stringify and quote with while loops ([`81582b9`](https://github.com/com-vitthalmirji/toon4s/commit/81582b9f161a57a6a56ef20c20fbbd9ae65aeeda)) by @vim89
- add early exit optimization to extractTabularHeader ([`8cc34c7`](https://github.com/com-vitthalmirji/toon4s/commit/8cc34c70a76e51cdd3fd8d05e2c58a144e20426b)) by @vim89



### Other
- scalafmt ([`cfd0fa6`](https://github.com/com-vitthalmirji/toon4s/commit/cfd0fa61bb71e9b6d3b1497b9fe9802928fe5082)) by @vim89
- updated toon compare svg ([`d3e3028`](https://github.com/com-vitthalmirji/toon4s/commit/d3e302850227817840b330a5b2a551f1efb7af83)) by @vim89
- pr_number: ([`31de3f8`](https://github.com/com-vitthalmirji/toon4s/commit/31de3f8b3bfeca6e8a8a01ffc8bdb7906f80781a)) [#41](https://github.com/com-vitthalmirji/toon4s/pull/41) by @vim89


## [0.3.2] - 2025-11-20


### Other
- pr_number: ([`84688a1`](https://github.com/com-vitthalmirji/toon4s/commit/84688a1e568c5c0c2bffb633c4705f9ad76fc7ec)) [#36](https://github.com/com-vitthalmirji/toon4s/pull/36) by @vim89
- pr_number: ([`14132f8`](https://github.com/com-vitthalmirji/toon4s/commit/14132f84f64c7c8edb1a61ab5eeee10d1f5c8453)) [#37](https://github.com/com-vitthalmirji/toon4s/pull/37) by @vim89
- pr_number: ([`a48e0b1`](https://github.com/com-vitthalmirji/toon4s/commit/a48e0b14c4329ea1c5fd7d30de355136ced9f957)) [#38](https://github.com/com-vitthalmirji/toon4s/pull/38) by @vim89
- Merge remote-tracking branch 'origin/main' into fix-ci-release-env ([`7fc3cf7`](https://github.com/com-vitthalmirji/toon4s/commit/7fc3cf7e63686d17b6615cb7279c526aac013d27)) by @vim89
- pr_number: ([`158959e`](https://github.com/com-vitthalmirji/toon4s/commit/158959e1bcfe8e5910e7b937ac200b57892f78eb)) [#39](https://github.com/com-vitthalmirji/toon4s/pull/39) by @vim89


## [0.3.1] - 2025-11-20


### Bug fixes
- Force sbt-ci-release to do full release via CI_RELEASE env ([`480e896`](https://github.com/com-vitthalmirji/toon4s/commit/480e896a06d025e9e436041bce5176a6c76edcb2)) by @vim89
- ci-release step exports both CI_COMMIT_TAG and BUILD_SOURCEBRANCH (alongside GITHUB_REF) with the actual tag being released. ([`07be7ec`](https://github.com/com-vitthalmirji/toon4s/commit/07be7ec387ae2963bee31e2669d8a4409e32bad6)) by @vim89
- Maven release namespace and doc prerequisites ([`c366254`](https://github.com/com-vitthalmirji/toon4s/commit/c36625445041ed697fca17d9524c2aba5239a65e)) by @vim89
- ci+release reuse or rerun CI before publishing, document dual Scala artifacts ([`750ef81`](https://github.com/com-vitthalmirji/toon4s/commit/750ef816f27cd53ef1c05a145a18b28677274767)) by @vim89



### Documentation
- updated WORKFLOWS.md [skip-ci] [skip-release] ([`0e6841e`](https://github.com/com-vitthalmirji/toon4s/commit/0e6841e8baf5713474c5e4e7270ca1df37987666)) by @vim89
- fix Scaladoc examples blocking release ([`36a228b`](https://github.com/com-vitthalmirji/toon4s/commit/36a228b05d7880e9dde95a9ada849b75dc4c3e34)) by @vim89



### Continuous Integration
- add scaladoc job and run main pushes for release reuse ([`90b0fb0`](https://github.com/com-vitthalmirji/toon4s/commit/90b0fb010884f08680a608127699c4e77a9780c9)) by @vim89
- add scaladoc job and run main pushes for release reuse ([`e91ff08`](https://github.com/com-vitthalmirji/toon4s/commit/e91ff084d41dc32fc01744a5bbbd4040ffd30663)) by @vim89



### Other
- pr_number: ([`e83e183`](https://github.com/com-vitthalmirji/toon4s/commit/e83e183d8005b74fb3d7afab0373c9d5ea7b1cb0)) [#33](https://github.com/com-vitthalmirji/toon4s/pull/33) by @vim89
- pr_number: ([`20b637d`](https://github.com/com-vitthalmirji/toon4s/commit/20b637d14f16965a5fc06621c0345133004c5472)) [#34](https://github.com/com-vitthalmirji/toon4s/pull/34) by @vim89
- pr_number: ([`d940601`](https://github.com/com-vitthalmirji/toon4s/commit/d940601e0ede7f6b797a944a2d115e137037ef3a)) [#35](https://github.com/com-vitthalmirji/toon4s/pull/35) by @vim89


## [0.3.0] - 2025-11-19


### Features
- Add visitor pattern for zero-overhead tree processing ([`bdf8b2d`](https://github.com/com-vitthalmirji/toon4s/commit/bdf8b2dc13441f1681529162395eabffde294789)) by @vim89
- Add snapshot release workflow ([`ee74d09`](https://github.com/com-vitthalmirji/toon4s/commit/ee74d099d0f4fa85b77e35c533ee81d06fa9c7b8)) by @vim89
- Configure clean SNAPSHOT versioning for Maven Central ([`7853553`](https://github.com/com-vitthalmirji/toon4s/commit/7853553163ab5cd1a5b711379f457f4bdb6b05c2)) by @vim89
- Add snapshot release workflow ([`d48d0a0`](https://github.com/com-vitthalmirji/toon4s/commit/d48d0a08dc8c15bd0318ce9cf088f0dc016ec562)) by @vim89



### Bug fixes
- Remove manual publishTo override, use sbt-ci-release defaults ([`5cbb704`](https://github.com/com-vitthalmirji/toon4s/commit/5cbb7045e0f2292629b3908bb7d57a5c748e5f54)) by @vim89
- Ensure tags always have successful releases ([`139e291`](https://github.com/com-vitthalmirji/toon4s/commit/139e29189d83443777b788a5c2e2bbdc232c59f1)) by @vim89
- Remove custom version logic that breaks sbt-ci-release ([`b723d20`](https://github.com/com-vitthalmirji/toon4s/commit/b723d206960fe51b1bc50a3fac36d79121f7c1c1)) by @vim89
- Add strict version validation in release workflow ([`03c4e22`](https://github.com/com-vitthalmirji/toon4s/commit/03c4e22179bfcf9da86f7d97b5e3570695714234)) by @vim89
- Strip whitespace from version string using xargs ([`ec38593`](https://github.com/com-vitthalmirji/toon4s/commit/ec38593e48bca22d5311b5fb240d7a14c228cc1b)) by @vim89



### Documentation
- Add stack safety comment to TreeWalker dispatch ([`7af1d48`](https://github.com/com-vitthalmirji/toon4s/commit/7af1d4884d64a25278079259209d2bdb501289a3)) by @vim89



### Other
- pr_number: ([`80d9793`](https://github.com/com-vitthalmirji/toon4s/commit/80d97930e9cdecaf400053317e3f26c54bff3cf1)) [#26](https://github.com/com-vitthalmirji/toon4s/pull/26) by @vim89
- Merge remote-tracking branch 'origin/feat-visitor-pattern' into feat-visitor-pattern ([`0548a3e`](https://github.com/com-vitthalmirji/toon4s/commit/0548a3e4934ababa1f72ee90e2500fdea8815832)) by @vim89
- pr_number: ([`b726873`](https://github.com/com-vitthalmirji/toon4s/commit/b7268738e22d4eaf45fbdf97aa406d7ff21194a2)) [#29](https://github.com/com-vitthalmirji/toon4s/pull/29) by @vim89
- pr_number: ([`51c462d`](https://github.com/com-vitthalmirji/toon4s/commit/51c462dadb01257800c8b11d5ce271a293354a6f)) [#30](https://github.com/com-vitthalmirji/toon4s/pull/30) by @vim89
- Merge remote-tracking branch 'origin/main' into fix-auto-tag-release-trigger ([`3c50fec`](https://github.com/com-vitthalmirji/toon4s/commit/3c50fec917f84cd4ced9b2e0e04c05d854c040d1)) by @vim89
- pr_number: ([`4023673`](https://github.com/com-vitthalmirji/toon4s/commit/402367385706fc93ab53ae572809926febc4d660)) [#31](https://github.com/com-vitthalmirji/toon4s/pull/31) by @vim89
- Merge remote-tracking branch 'origin/main' into fix-auto-tag-release-trigger ([`86d2bec`](https://github.com/com-vitthalmirji/toon4s/commit/86d2bec922a4ffef2086e3b20cf97f7b90fddad1)) by @vim89
- pr_number: ([`34aadc3`](https://github.com/com-vitthalmirji/toon4s/commit/34aadc37b6203d5f9246b462edce571751e44326)) [#32](https://github.com/com-vitthalmirji/toon4s/pull/32) by @vim89


## [0.2.2] - 2025-11-10


### Other
- pr_number: ([`a0f910c`](https://github.com/com-vitthalmirji/toon4s/commit/a0f910c5ea28d66112162bebf424dee524f12c9e)) [#24](https://github.com/com-vitthalmirji/toon4s/pull/24) by @vim89
- pr_number: ([`15dd3c3`](https://github.com/com-vitthalmirji/toon4s/commit/15dd3c32ca7d585ad05b299337d44abc7c99bd0b)) [#25](https://github.com/com-vitthalmirji/toon4s/pull/25) by @vim89


## [0.2.1] - 2025-11-10


### Bug fixes
- set GITHUB_REF env var for sbt-ci-release tag detection ([`e762bc4`](https://github.com/com-vitthalmirji/toon4s/commit/e762bc40e17b90d4b5a4fa8b105078e0f423b5c0)) by @vim89



### Other
- Merge remote-tracking branch 'origin/main' into chroe-scaladocs-bug-fix ([`19f6bb2`](https://github.com/com-vitthalmirji/toon4s/commit/19f6bb2f48734b98a6eadd8ae84d9a31a7597c5e)) by @vim89
- pr_number: ([`b4899a1`](https://github.com/com-vitthalmirji/toon4s/commit/b4899a11c65d3eeaac47b9a60322500d7cb8cdd6)) [#23](https://github.com/com-vitthalmirji/toon4s/pull/23) by @vim89


## [0.2.0] - 2025-11-09


### Features
- add commit hashes and PR links to changelog ([`ca99ed2`](https://github.com/com-vitthalmirji/toon4s/commit/ca99ed2b0d4a74ee554aa7ffc61adfce512714ac)) by @vim89
- enhance changelog to support forked PRs and show contributors ([`ca79b56`](https://github.com/com-vitthalmirji/toon4s/commit/ca79b5660b49e7ab96c4bb5141f42bf30eac45ad)) by @vim89
- changelog updates after release with auto PR branch sync ([`4f2d83b`](https://github.com/com-vitthalmirji/toon4s/commit/4f2d83baac2ae7290529f5ad91cf6de9462e8d0d)) by @vim89
- changelog updates after release with auto PR branch sync ([`d1c4ff2`](https://github.com/com-vitthalmirji/toon4s/commit/d1c4ff2243aa7145b21fb06cd21550ea79d20a3e)) [#21](https://github.com/com-vitthalmirji/toon4s/pull/21) by @vim89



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
- test ([`a6578eb`](https://github.com/com-vitthalmirji/toon4s/commit/a6578eb171f149a863c004da5f21f4242bc48139)) by @vim89



### Other
- updated release notes ([`2b357ba`](https://github.com/com-vitthalmirji/toon4s/commit/2b357bab9291df81ff50c79c9ed8feb52caf9df0)) by @vim89
- pr_number: ([`8f7b012`](https://github.com/com-vitthalmirji/toon4s/commit/8f7b0126d3f1bc9ad0e382d887cfc2a8a0f6f412)) [#16](https://github.com/com-vitthalmirji/toon4s/pull/16) by @vim89
- Merge remote-tracking branch 'origin/main' into chroe-scaladocs-bug-fix ([`e63a67f`](https://github.com/com-vitthalmirji/toon4s/commit/e63a67f21072d65075f9a7185e358e83af9badb3)) by @vim89
- pr_number: ([`d1c6a90`](https://github.com/com-vitthalmirji/toon4s/commit/d1c6a90cd504f6a00e1add3b81981b4b331ce91e)) [#18](https://github.com/com-vitthalmirji/toon4s/pull/18) by @vim89
- Merge remote-tracking branch 'origin/main' into chroe-scaladocs-bug-fix ([`fe01bd3`](https://github.com/com-vitthalmirji/toon4s/commit/fe01bd3de8b85823e949685078fbb1252c7caafe)) by @vim89
- pr_number: ([`85da02e`](https://github.com/com-vitthalmirji/toon4s/commit/85da02e06af2afc0255b62223cafd37b6ed132d2)) [#19](https://github.com/com-vitthalmirji/toon4s/pull/19) by @vim89
- pr_number: ([`87be716`](https://github.com/com-vitthalmirji/toon4s/commit/87be7162d51e403f524b7d041a1b13f23d65f14a)) [#20](https://github.com/com-vitthalmirji/toon4s/pull/20) by @vim89


## [0.1.2] - 2025-11-09


### Bug fixes
- update github workflows and dependencies ([`6a5c667`](https://github.com/com-vitthalmirji/toon4s/commit/6a5c66718d3b9d75bb27ddac707336a3180212d1)) by @vim89
- auto-tag paths-ignore and ci duplication issues ([`a307025`](https://github.com/com-vitthalmirji/toon4s/commit/a307025340c9689372319a5f26f676c67b1f1158)) by @vim89



### Other
- Merge remote-tracking branch 'origin/main' into chroe-scaladocs-bug-fix ([`c24beee`](https://github.com/com-vitthalmirji/toon4s/commit/c24beee785de48d5b8ba5faa2bcb58da6f46f40f)) by @vim89
- pr_number: ([`b38cfe1`](https://github.com/com-vitthalmirji/toon4s/commit/b38cfe11a4eb49f4c48b5d70c2be908796cfbf78)) [#14](https://github.com/com-vitthalmirji/toon4s/pull/14) by @vim89
- pr_number: ([`4ace022`](https://github.com/com-vitthalmirji/toon4s/commit/4ace02278558fdef98238482e3bec3a799986eae)) [#15](https://github.com/com-vitthalmirji/toon4s/pull/15) by @vim89


## [0.1.1] - 2025-11-09


### Features
- add workflow_dispatch trigger for manual releases ([`f7e8ad5`](https://github.com/com-vitthalmirji/toon4s/commit/f7e8ad5fc8c737625e17f445f511d9f615a44a73)) by @vim89



### Bug fixes
- Simplify release.yml ([`e7d2c5c`](https://github.com/com-vitthalmirji/toon4s/commit/e7d2c5c558e5379aa4216bb8946b6935db5c7f9a)) by @vim89



### Documentation
- Update README to reflect JVM support instead of Scala ([`3f66504`](https://github.com/com-vitthalmirji/toon4s/commit/3f665048c7ffb19a573977fa14daa5ea67bd0b6e)) by @vim89
- Updated README.md and SCALA-TOON-SPECIFICATION.md ([`5b50d69`](https://github.com/com-vitthalmirji/toon4s/commit/5b50d690a970e628e90cff771a271c88c4eddc01)) by @vim89



### Chores
- run scalafmt ([`5c37b95`](https://github.com/com-vitthalmirji/toon4s/commit/5c37b953b39d4739f6c4676c8aa2c9f90859aae0)) by @He-Pin
- Add toonResult ([`9ab7e09`](https://github.com/com-vitthalmirji/toon4s/commit/9ab7e096a3c99f3f2379dfb2adf3773218e59bfb)) by @He-Pin
- Rewrite ToonResult in Scala ([`02fadc9`](https://github.com/com-vitthalmirji/toon4s/commit/02fadc925c35941c5273026cbe92dd73c45da10b)) by @He-Pin



### Other
- updated benchmarks to log in CI for forked repo PR and comment on PRs ([`54a33b5`](https://github.com/com-vitthalmirji/toon4s/commit/54a33b5db1f9f7145b10ca2891bc67d2c73def64)) by @vim89
- pr_number: ([`c93846a`](https://github.com/com-vitthalmirji/toon4s/commit/c93846ace04f5250565729f7c9be215781bd7f1a)) [#3](https://github.com/com-vitthalmirji/toon4s/pull/3) by @vim89
- pr_number: ([`7faf7dd`](https://github.com/com-vitthalmirji/toon4s/commit/7faf7dd56371d71d0d386f2ca8c67a13ed90e83d)) [#4](https://github.com/com-vitthalmirji/toon4s/pull/4) by @vim89
- pr_number: ([`b5b4bad`](https://github.com/com-vitthalmirji/toon4s/commit/b5b4bad93d924dfa668c9b2aa77347407cdf8487)) [#10](https://github.com/com-vitthalmirji/toon4s/pull/10) by @vim89
- Scaladocs bug-fixes ([`e02ce50`](https://github.com/com-vitthalmirji/toon4s/commit/e02ce508630b852d232404eb6ce1bf5cba169880)) by @vim89
- pr_number: ([`fb06527`](https://github.com/com-vitthalmirji/toon4s/commit/fb065272ddd6d275d3faeb9e4d2c7283799ff50e)) [#11](https://github.com/com-vitthalmirji/toon4s/pull/11) by @vim89
- pr_number: ([`4b104b2`](https://github.com/com-vitthalmirji/toon4s/commit/4b104b2a12f6e7b5500da2a1e474d316450d5322)) [#12](https://github.com/com-vitthalmirji/toon4s/pull/12) by @vim89
- Fix scaladocs issue ([`bf92e69`](https://github.com/com-vitthalmirji/toon4s/commit/bf92e698ccb7a0789496847cdb71356ed5e60d72)) by @vim89
- pr_number: ([`f6b8ebd`](https://github.com/com-vitthalmirji/toon4s/commit/f6b8ebd8d4d8f3a92ab2ac3deca8b7e7fa7cff4b)) [#13](https://github.com/com-vitthalmirji/toon4s/pull/13) by @vim89


## [0.1.0] - 2025-11-08


### Breaking changes
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`c3286f8`](https://github.com/com-vitthalmirji/toon4s/commit/c3286f8e2328352cfe51dd7bddf3d6b270f140d5)) by @vim89
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`cd62a96`](https://github.com/com-vitthalmirji/toon4s/commit/cd62a96c955f28cabf3352d547bb7cc27ff88900)) by @vim89
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`a3d1c89`](https://github.com/com-vitthalmirji/toon4s/commit/a3d1c8964a056cc7cd58ff3af3af2c8bf29dd884)) by @vim89
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`83ad3f1`](https://github.com/com-vitthalmirji/toon4s/commit/83ad3f1ec1672ed3216376935ffbca8465818623)) by @vim89
- feat: toon4s v0.1.0 - production-grade TOON for Scala with idiomatic FP architecture ([`13cc026`](https://github.com/com-vitthalmirji/toon4s/commit/13cc0265f41ba3e64c6631d6497098212ed46931)) by @vim89
- toon4s: Token-Oriented Object Notation for Scala ([`c13ee97`](https://github.com/com-vitthalmirji/toon4s/commit/c13ee973dbe1ee39729ea97a060f576b27d85fa7)) by @vim89
- toon4s: Token-Oriented Object Notation for Scala ([`a044adb`](https://github.com/com-vitthalmirji/toon4s/commit/a044adb6c6e837dd1639d146b4ee7852e4430f16)) by @vim89
- toon4s: Token-Oriented Object Notation for Scala ([`8e5fde1`](https://github.com/com-vitthalmirji/toon4s/commit/8e5fde1a21634e61a4331e1caaeabbdf852aa9b9)) by @vim89
- toon4s: Token-Oriented Object Notation for Scala ([`2f55602`](https://github.com/com-vitthalmirji/toon4s/commit/2f55602a170b4429ad696edf7c9f950d7a51bc82)) by @vim89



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



### Other
- init ([`03433ff`](https://github.com/com-vitthalmirji/toon4s/commit/03433ff67b5303bf435a17b3e4215c355e16c893)) by @vim89
- Refine Scala idioms ([`99c49a7`](https://github.com/com-vitthalmirji/toon4s/commit/99c49a766e2ba269e786826a5c6959aa2e23653f)) by @vim89
- Initial commit ([`a9cd530`](https://github.com/com-vitthalmirji/toon4s/commit/a9cd530fc45e1c967cc7a90229286289c81589f3)) by @vim89
- init ([`0c962ed`](https://github.com/com-vitthalmirji/toon4s/commit/0c962edf7e5c04e7dd1a3ec9b935a24c783a2f1d)) by @vim89
- Merge branch 'main' into init ([`8fdb4a2`](https://github.com/com-vitthalmirji/toon4s/commit/8fdb4a28eb6517ec4e768134eaaaab065d69040a)) by @vim89
- Install sbt in CI ([`13aa828`](https://github.com/com-vitthalmirji/toon4s/commit/13aa828cde8d77235afef9645ce0ff298eba8028)) by @vim89
- Implement CLI encode/decode ([`7d4f785`](https://github.com/com-vitthalmirji/toon4s/commit/7d4f7858809fa4a887160f652d11302245b901b3)) by @vim89
- Revamp CI pipeline ([`087edbe`](https://github.com/com-vitthalmirji/toon4s/commit/087edbe7ef19cf9b7fde031372efcb2603c81860)) by @vim89
- Implement CLI encode/decode ([`422d630`](https://github.com/com-vitthalmirji/toon4s/commit/422d63051df04fc11c8085fe9a14c916f94b329c)) by @vim89
- Fix sbt property ordering for CI ([`aa07d73`](https://github.com/com-vitthalmirji/toon4s/commit/aa07d73ba987c779207aab6dfcc9d6e9ba96d45d)) by @vim89
- add deep links, quoting table + diagram; CLI: --stats flag ([`3a3abb6`](https://github.com/com-vitthalmirji/toon4s/commit/3a3abb6b1aa49000f1dee6f199901afafaa47913)) by @vim89
- pr_number: ([`aca60c8`](https://github.com/com-vitthalmirji/toon4s/commit/aca60c88bc7114a5ea47976f866266ffa770f906)) [#1](https://github.com/com-vitthalmirji/toon4s/pull/1) by @vim89
- Merge remote-tracking branch 'origin/main' ([`59818e0`](https://github.com/com-vitthalmirji/toon4s/commit/59818e04d6b6a916abbefc5566695cc2180be2af)) by @vim89


