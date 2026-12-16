# Changelog

## [0.4.0](https://github.com/Leberkas-org/servus.akka/compare/v0.3.16...v0.4.0) (2026-12-16)


### Features

* **transport:** add lean TCP transport with reconnect ([4b93010](https://github.com/Leberkas-org/servus.akka/commit/4b9301063b65638024aaf4c7164e2ae62080dfc1))


### Bug Fixes

* **docs:** pin esbuild for likec4 and build docs on Node 24 ([1b63822](https://github.com/Leberkas-org/servus.akka/commit/1b63822a194f64f13b48780251fd0bdc58f97f2b))

## [0.3.16](https://github.com/Leberkas-org/servus.akka/compare/v0.3.15...v0.3.16) (2026-11-10)


### Features

* add CircuitBreaker extensions (CreateCircuitBreaker on IActorContext/ActorSystem) ([0b7bc2f](https://github.com/Leberkas-org/servus.akka/commit/0b7bc2f868e0899fa663fee1909abedbd8dd0974))
* **tests:** Pass CancellationToken to async methods ([d9d8d27](https://github.com/Leberkas-org/servus.akka/commit/d9d8d27a74b681b8e0f43c8517d754f2bf363c66))


### Bug Fixes

* actor ref provider returns null, works in scopes, keyed, disposes ([8f8e3b3](https://github.com/Leberkas-org/servus.akka/commit/8f8e3b338d790b5228ec4f6b32dc2071600898da))
* passivate entities with a stop message and support Passivate ([e72933d](https://github.com/Leberkas-org/servus.akka/commit/e72933d07b23d37aea5996aea53de286124d8155))

## [0.3.15](https://github.com/Leberkas-org/servus.akka/compare/v0.3.14...v0.3.15) (2026-10-07)


### Features

* add Func&lt;Props,Props&gt; configure hook to ResolveActor/ResolveChildActor ([cf2768a](https://github.com/Leberkas-org/servus.akka/commit/cf2768aa5fad4246a74e4e71775bf159099d4c7c))
* add Props backoff extensions (BackoffOnFailure/BackoffOnStop) ([f07613f](https://github.com/Leberkas-org/servus.akka/commit/f07613f7318aef5e3e1d62d03ce837df5933223a))
* Remove unused tracing extensions ([e4e5f86](https://github.com/Leberkas-org/servus.akka/commit/e4e5f862b04b525cfedb0faf2633d3adabc66f28))
* Remove unused tracing extensions and add Servus ([#27](https://github.com/Leberkas-org/servus.akka/issues/27)) ([df3cad5](https://github.com/Leberkas-org/servus.akka/commit/df3cad56eb8381beb62db498443123a16322e025))

## [0.3.14](https://github.com/Leberkas-org/servus.akka/compare/v0.3.13...v0.3.14) (2026-06-02)


### Features

* add Vitepress docs ([#18](https://github.com/Leberkas-org/servus.akka/issues/18)) ([2f22a22](https://github.com/Leberkas-org/servus.akka/commit/2f22a22dc69a34165d6ceb15f42ed7d2721b0e8f))
* **ci:** setup Release Please and split CI/release workflows ([1074831](https://github.com/Leberkas-org/servus.akka/commit/10748311c1a3e3dc502f8cdebfcffde9c9c89ffa))
* **docs:** new bavarian forest theme ([6811542](https://github.com/Leberkas-org/servus.akka/commit/68115428159823f72fadcf3eee7ca590d84c9354))
* **rebranding:** Update company name and URLs ([997ba00](https://github.com/Leberkas-org/servus.akka/commit/997ba00dcd39509d4dce27427844d9bff2988211))


### Bug Fixes

* **docs:** moved entry point to docs folder ([f3c157e](https://github.com/Leberkas-org/servus.akka/commit/f3c157eaf642d9c126812e364fb16ea66500d178))
* **docs:** small dark theme color adjustment ([6d18ffb](https://github.com/Leberkas-org/servus.akka/commit/6d18ffb85e4e198528de2d88b2bfc0dd3412f1f9))
* readme docs link and remove old sections ([#26](https://github.com/Leberkas-org/servus.akka/issues/26)) ([e4fb053](https://github.com/Leberkas-org/servus.akka/commit/e4fb0533c7ebd023ca4e84e95e83b5f97ef6d538))
* **readme:** Remove outdated documentation section ([a86ab46](https://github.com/Leberkas-org/servus.akka/commit/a86ab46bfcb611e2b5bb3fad0ef90c463e0676aa))
* **readme:** Update docs link ([facbf28](https://github.com/Leberkas-org/servus.akka/commit/facbf288491b16cae1af7d8114847845eb482a2f))
