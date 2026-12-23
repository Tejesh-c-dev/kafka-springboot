# Phase 3 release manifest

Base revision c21d5311ad1bf618149f0bf54f8e8ca58efe93b1. Package the working-tree snapshot including untracked files. HEAD alone omits Phase 3.

## Verification on 2026-12-23

KafkaBatchReplayIT passed alone with an embedded broker and mock repository. Set PHASE3_KAFKA_IT=true and run `mvn -o -B -pl kafka-consumer-database -Dtest=KafkaBatchReplayIT test`. The other seven summaries are prior Surefire evidence. Phase3IntegrationIT reads db/phase3-event-id.sql directly. Earlier reports lack input digests. These hashes pin current sources and evidence together without retroactively proving historical byte identity.

| Suite | Passed | Evidence |
|---|---:|---|
| KafkaBatchReplayIT | 1 | Isolated |
| KafkaDatabaseConsumerTest | 7 | Prior |
| KafkaErrorHandlerConfigTest | 1 | Prior |
| KafkaListenerMonitorTest | 3 | Prior |
| Phase3IntegrationIT | 3 | Prior |
| WikimediaDataRepositoryIT | 3 | Prior |
| WikimediaEventIdExtractorTest | 21 | Prior |
| WikimediaSchemaTest | 14 | Prior |

## Packaging checks

- Verify 18 implementation and test files plus runbook, 15 unchanged files and eight text summaries. Include this manifest as entry 43.
- Keep SQL and runbook alongside the runtime deliverable. Retain tests and evidence in the source bundle. Exclude build directories, dumps, logs and credentials.
- Record the ZIP digest separately and the runtime JAR digest at build time. Production execution requires every runbook gate.

## SHA-256 inventory

Paths are relative to the archive root. Hashes cover exact bytes and exclude this manifest.

### Phase 3

~~~text
e819895d05f2275946845f902a27c45ceb5ab020d63367f5c0719ba56ac9252d  kafka-consumer-database/PHASE3-RUNBOOK.md
95e9def2664b97f31d2af82852f240c40d82ddda63dacff7e578848965bda40c  kafka-consumer-database/db/phase3-event-id.sql
eb4859ce6cfa2a2c50c2c34ff8cb6e29c60575cf8a34d0d6fe0e900a55b7b3e9  kafka-consumer-database/pom.xml
23ccbf084860129a3993fcde125c9d469b3bf51de2c9be6eea3f6f6f9837ca32  kafka-consumer-database/src/main/java/net/javaguides/springboot/KafkaDatabaseConsumer.java
8f92b9fe844ed979df55d38c2eee528609dc77e3c8e481843844b3182eba2e66  kafka-consumer-database/src/main/java/net/javaguides/springboot/KafkaErrorHandlerConfig.java
a6373b03b394bc0e8eb65df60ae67fa2fefb1a8b61387b1d26ab73f48995522e  kafka-consumer-database/src/main/java/net/javaguides/springboot/KafkaListenerMonitor.java
806490c60b951a0451cb80610344dd7cc8e313e996f53053eece2af09912e742  kafka-consumer-database/src/main/java/net/javaguides/springboot/WikimediaEventIdExtractor.java
49f8c3c4d86fe2016f2efc0ddb05c2fc47cb66d6f7763f60624320a5c0f58a39  kafka-consumer-database/src/main/java/net/javaguides/springboot/WikimediaSchema.java
cb28a6cdfd6b2cb079f191e1f629747526a1b2f51fa4f49769452d6e1120d54f  kafka-consumer-database/src/main/java/net/javaguides/springboot/entity/WikimediaData.java
6ab4b755a1a27651bf987e80e818e0c9b25e8696ee1bd81ec32aae95996d0ef6  kafka-consumer-database/src/main/java/net/javaguides/springboot/repository/WikimediaDataRepository.java
63075e096d3d4f965392d45b2d549aba21a57518885906303c5535709ad92437  kafka-consumer-database/src/main/resources/application.properties
04869fa70519b795b06109504e91b642ff625b58f7288d4479a7f4f522ca480f  kafka-consumer-database/src/test/java/net/javaguides/springboot/KafkaBatchReplayIT.java
f5a65ed3d613052a064fac59b6098efa66601e0f0a52ee0b4aa22f60d32a681f  kafka-consumer-database/src/test/java/net/javaguides/springboot/KafkaDatabaseConsumerTest.java
350ae864ee860c9c23f818215ae87df39084567032ae4cdbf7ba5192ff78e44b  kafka-consumer-database/src/test/java/net/javaguides/springboot/KafkaErrorHandlerConfigTest.java
33077a30ae1f220974fa822796a61ffcbc7d100a651d9160cfb185cd4c28eaf7  kafka-consumer-database/src/test/java/net/javaguides/springboot/KafkaListenerMonitorTest.java
e277a8019ce12cb046233d5038e95533f53a18c3951081455d4da1937c162a75  kafka-consumer-database/src/test/java/net/javaguides/springboot/Phase3IntegrationIT.java
ac0164b901b135d7235c96335b62a08c9b16552b966667c9431f6eb3c43e8149  kafka-consumer-database/src/test/java/net/javaguides/springboot/WikimediaDataRepositoryIT.java
f347403546cab629f52d1845bb752dd0b19b90e74602119e7b1f3fc5508a57b9  kafka-consumer-database/src/test/java/net/javaguides/springboot/WikimediaEventIdExtractorTest.java
d667e200ed16f2e24a2b7109ea3de422af1d4c92b6abdd6c45026fc1a550c540  kafka-consumer-database/src/test/java/net/javaguides/springboot/WikimediaSchemaTest.java
~~~

### Unchanged baseline

~~~text
c30fae20ab37a0355836267e19149e383e0a73a9bebb032bed13c0845f7ca0a6  .gitignore
46b0acdfe3da08b3f40d25bd135858b6014ee62b92883768995c946a3b446bd6  .mvn/wrapper/maven-wrapper.jar
f97988ecc0828d4fc96a72043838af8352c677dcdccd513fe75a26153042f8aa  .mvn/wrapper/maven-wrapper.properties
82b1107efd7b4d94c804a34eb33b294670979ee34ceb512f05790a55a8d11075  README.md
a4a5cbb38c39dd3aa2ef92f4981dabb917f0ee636e2272bdbf0168606413e1dd  kafka-consumer-database/src/main/java/net/javaguides/springboot/SpringBootConsumerApplication.java
8c8217cc5171e3676f167b03e8c30782df7cce9cc2331e44d65c487634e730a8  kafka-producer-wikimedia/pom.xml
61391adac67b7e3429720bb1d1451571cea5fb398c4349d9a22229bd3602ce0c  kafka-producer-wikimedia/src/main/java/net/javaguides/springboot/KafkaTopicConfig.java
81238df08988a283be3c721d3b4fb9075e7d6df0a9dd7d5bdcd679a3e32855d7  kafka-producer-wikimedia/src/main/java/net/javaguides/springboot/SpringBootProducerApplication.java
129384cd5af534b51441fc530a92e8ef82457c8750dcbea997a9ec92748d0e06  kafka-producer-wikimedia/src/main/java/net/javaguides/springboot/WikimediaChangesHandler.java
854b011e55c17c120001be0734f3643050c2c5a6c7eb304f87f1eb77a94acffb  kafka-producer-wikimedia/src/main/java/net/javaguides/springboot/WikimediaChangesProducer.java
71325a67835f3d301639b6bcf266523c47cce682900c15adf003829930722db9  kafka-producer-wikimedia/src/main/resources/application.properties
aef2429f5885605ad6d6289807400a7aadeba4376200059ad90beecb00f72221  kafka-producer-wikimedia/src/test/java/net/javaguides/springboot/WikimediaChangesHandlerTest.java
4591ada725d05dbb596064ff1540d673a6252036699596d279ce8117606e823f  mvnw
6d19e53372cb157e46f62b648832d34ab12f0e6b6b9f5f10b643f1f010bcc4c9  mvnw.cmd
005dae980772d9610818b044786c984dd14a47ba572a7bed7f99083d11607f03  pom.xml
~~~

### Test evidence

~~~text
ea53d6342875f672b83f1ee43126dc9add014fcc327d56da91b29ac64af5020b  evidence/net.javaguides.springboot.KafkaBatchReplayIT.txt
6d3537fc142e2b5b3fb5012602cd74456b76782515a38748b6850d19f68423e8  evidence/net.javaguides.springboot.KafkaDatabaseConsumerTest.txt
1ac0881535ad114e4b4fd31c8908f8cbbbf66349ee69012b20f4e0fce741d629  evidence/net.javaguides.springboot.KafkaErrorHandlerConfigTest.txt
4128f07b57346fecbc33bbe60bc39f998036a408683c44b6113b15cc456947c7  evidence/net.javaguides.springboot.KafkaListenerMonitorTest.txt
500c1f57c7e09eb8c0ea5469910b154aa03b15d38ee3cfd8cc26ad9778343690  evidence/net.javaguides.springboot.Phase3IntegrationIT.txt
e891e5d250cb4a1717af777d8063b48b63c73b5e5843ced43ab6ef546869db41  evidence/net.javaguides.springboot.WikimediaDataRepositoryIT.txt
70cd77ec48f6e0746ff365755d515e8e7bf2b49ba6b47f063630a0fbc6630fb2  evidence/net.javaguides.springboot.WikimediaEventIdExtractorTest.txt
ceb2363a3a227ca9faf037dee1cc684f8ca428b613cc3d8b917d2b8f7ed52978  evidence/net.javaguides.springboot.WikimediaSchemaTest.txt
~~~
