# connectrpc-spring

[![CI](https://github.com/neilpmas/connectrpc-spring/actions/workflows/ci.yml/badge.svg)](https://github.com/neilpmas/connectrpc-spring/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/dev.neilmason/connectrpc-spring-core)](https://central.sonatype.com/artifact/dev.neilmason/connectrpc-spring-core)

Serves the [Connect protocol](https://connectrpc.com) from your existing gRPC service definitions, on plain Spring WebFlux — no code changes to the service itself. Connect is wire-compatible with ordinary HTTP, so a browser `fetch()` or a plain `curl` can call a gRPC service directly, without a gRPC-Web proxy or a hand-written REST controller. Currently supports unary RPCs only -- see [System Requirements](https://neilpmas.github.io/connectrpc-spring/system-requirements.html) for the full scope.

This is the Spring Boot-agnostic core (it still depends on Spring WebFlux and Spring Security’s core module), mirroring [`spring-grpc`](https://github.com/spring-projects/spring-grpc)'s real split between its core and Boot integration. Most users building a Spring Boot application want the autoconfigured starter instead: [`connectrpc-spring-boot`](https://github.com/neilpmas/connectrpc-spring-boot).

Full documentation: [neilpmas.github.io/connectrpc-spring](https://neilpmas.github.io/connectrpc-spring/).

## Install

```xml
<dependency>
    <groupId>dev.neilmason</groupId>
    <artifactId>connectrpc-spring-core</artifactId>
    <version>0.1.3</version>
</dependency>
```

Available on [Maven Central](https://central.sonatype.com/artifact/dev.neilmason/connectrpc-spring-core).

## Getting Started

The [`gs-connect-rpc`](https://github.com/neilpmas/gs-connect-rpc) guide walks through adding the Spring Boot starter to an existing gRPC service and calling it over HTTP in about 15 minutes.

## License

[Apache License, Version 2.0](LICENSE)
