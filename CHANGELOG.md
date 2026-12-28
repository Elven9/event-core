# Changelog

## [0.4.0](https://github.com/Elven9/event-core/compare/v0.3.0...v0.4.0) (2026-12-28)


### Features

* **bus:** add pool name helpers for job subjects and consumers ([6b93ad2](https://github.com/Elven9/event-core/commit/6b93ad21e2ebbe5523be538071d9ee1eee0c839f))
* **client:** check the target consumer exists before Push ([b66e390](https://github.com/Elven9/event-core/commit/b66e390b906a73d58eef7f9bd98d1c7efebb411b))
* **client:** route jobs by pool with WithPool ([4d967f3](https://github.com/Elven9/event-core/commit/4d967f302d6b61d31d085756bce8e2ce405c7fc3))
* **exporter:** label job metrics by pool ([3a5aa20](https://github.com/Elven9/event-core/commit/3a5aa201c2ff327fca6b9986f9519c5c8fd0c5f3))
* **provision:** read the deployment's pools from --pools ([4ab01bb](https://github.com/Elven9/event-core/commit/4ab01bb995e529eeff205319208438c666759196))
* **schema:** add PiAgentOptions to agent job payloads ([da916e6](https://github.com/Elven9/event-core/commit/da916e6188dfbc617c5012c6da7c4b15c3383464))
* **schema:** route jobs by pool on job.run.{pool}.{kind} ([56f6455](https://github.com/Elven9/event-core/commit/56f6455347b5402f8c83bac7af01c2b12dbea0a1))
* **testkit:** add WithPools to provision extra pools ([657ad85](https://github.com/Elven9/event-core/commit/657ad8589a812c3c65be01f9c9d42666e9aa85a7))
* **topology:** provision one consumer per pool and job kind ([bc4c66d](https://github.com/Elven9/event-core/commit/bc4c66d4ae0ce112f55b27ac5fa3add37de979c5))

## [0.3.0](https://github.com/Elven9/event-core/compare/v0.2.0...v0.3.0) (2026-12-28)


### Features

* **client:** add an outbox that retries outcome events ([f38b854](https://github.com/Elven9/event-core/commit/f38b85403bd3f88f63bf8a0ebbef6306516e1e56))
* **client:** connect over WebSocket with headers and ping interval ([9f4d74e](https://github.com/Elven9/event-core/commit/9f4d74e39a3e90b6da0228c3b86f354cf6e4e27d))
* **client:** publish JobFailed when a delivery's heartbeats run out ([9844722](https://github.com/Elven9/event-core/commit/9844722a27b8a38d07d76baae911bc79bcc831bf))
* **client:** queue Done/RequestReview events on the last attempt ([7f90e86](https://github.com/Elven9/event-core/commit/7f90e86f5b514669c5542cdc44ed97345e56af02))
* **client:** route every JobFailed through the outbox ([721e4d8](https://github.com/Elven9/event-core/commit/721e4d867ecd9fcf0cfcee1a0ed53cd625c49435))
* **deploy:** expose NATS WebSocket listener on port 8080 ([7401945](https://github.com/Elven9/event-core/commit/74019450ad62a733e3f453a556461c1a4e51ac67))
* **testkit:** add WithWebSocket and Server.WebSocketURL ([b7c5e68](https://github.com/Elven9/event-core/commit/b7c5e68ade6a9c29c0454472adeb38eeedb477ea))

## [0.2.0](https://github.com/Elven9/event-core/compare/v0.1.0...v0.2.0) (2026-12-28)


### Features

* **client:** add Delivery.RequestReview ([5c6087a](https://github.com/Elven9/event-core/commit/5c6087a4219258459fa0a722cc3704b85d6d7d1c))
* **client:** stream review requests in Watch ([ebe94d4](https://github.com/Elven9/event-core/commit/ebe94d489b9cf5921a00d25beb4ae2e467419b0e))
* **exporter:** count review requests as a job outcome ([5dfb5bc](https://github.com/Elven9/event-core/commit/5dfb5bcd24af975b95b99a78a2ad1c5f7ff40a86))
* **schema:** add agent job payloads and JobReviewRequested ([05e1c32](https://github.com/Elven9/event-core/commit/05e1c32c5fec8056732131cb089462aa4525a5ed))


### Bug Fixes

* **client:** return ErrExpired right after MaxRunTime passes ([84c0f32](https://github.com/Elven9/event-core/commit/84c0f32315b2fd4fadd5e40d29f899659d766140))
* **topology:** cover job.review_requested subjects in JOB_EVENTS ([53deb1c](https://github.com/Elven9/event-core/commit/53deb1c120606dff4b20739a7fbad916cb13bc66))

## 0.1.0 (2026-12-26)


### Features

* **bus:** route, label and publish proto events ([5710547](https://github.com/Elven9/event-core/commit/5710547faf3cef4825e662164b2e1796ce1b3d49))
* **client:** add Connect, Close and Push with the public errors ([0fd4dfb](https://github.com/Elven9/event-core/commit/0fd4dfb974cf4c778d865cf0819e808407de4568))
* **client:** add Subscribe with deliveries finished by Done or Fail ([448430d](https://github.com/Elven9/event-core/commit/448430d3c3dde0f7a6bc939033d84b205cefefff))
* **client:** add Watch to stream job lifecycle events ([b3812df](https://github.com/Elven9/event-core/commit/b3812df2b16721cb0fecec03616dfb831cd0fcf9))
* **deploy:** add docker compose for a single NATS JetStream node ([90b3cb6](https://github.com/Elven9/event-core/commit/90b3cb631d1827130ed2ef6dcac8d440a56d808a))
* **exporter:** add the exporter command with flags and env ([d050e47](https://github.com/Elven9/event-core/commit/d050e4729b949346a3b4752a93d591df07e5f5e9))
* **exporter:** count NATS event traffic as Prometheus metrics ([3ebd743](https://github.com/Elven9/event-core/commit/3ebd743bc6a3c5569d78e8cb097c4ba8a71cd184))
* **provision:** add the provision CLI ([3243750](https://github.com/Elven9/event-core/commit/3243750a8be936d6db83671fc52cf26613d43dc1))
* **schema:** add event and job protos with generated Go code ([a5bdf1a](https://github.com/Elven9/event-core/commit/a5bdf1a696ffe95c2083cb69413305989ae4f68c))
* **testkit:** add WithoutTopology and WithoutJetStream options ([3600a9f](https://github.com/Elven9/event-core/commit/3600a9f70609dca1e3a5e14c9f87699ebe4ab47c))
* **testkit:** provision the topology in RunServer by default ([0d9d5a3](https://github.com/Elven9/event-core/commit/0d9d5a362f591c5aba9263fcc9b32fcb74a7d8f0))
* **testkit:** restart the embedded server on the same port and store ([ba600d5](https://github.com/Elven9/event-core/commit/ba600d552baae77661a9a9d9a8a1292029ff96d6))
* **testkit:** start an embedded nats-server for tests ([eeea98c](https://github.com/Elven9/event-core/commit/eeea98c9c01e1d841cb502ab6bb0726a231e2d1f))
* **topology:** apply streams and consumers with dry run ([6a04c75](https://github.com/Elven9/event-core/commit/6a04c750c8bdf2c86fee73021bd034010fcc2796))
* **topology:** define streams and consumers and validate routes ([8a1700e](https://github.com/Elven9/event-core/commit/8a1700e496262679f2a3ffc00c49eaa9e995a98e))


### Bug Fixes

* **exporter:** skip JetStream consumer deliveries on &gt; ([182e7bf](https://github.com/Elven9/event-core/commit/182e7bf119b3c1b7725f4c369f792fd5fe7bb9f3))
* **provision:** exit 0 when asked for --help ([1c4f6e3](https://github.com/Elven9/event-core/commit/1c4f6e3c3278e3740aa27d7c9905056f5e048b44))
