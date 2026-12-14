/*
 * Copyright 2026-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package dev.neilmason.connect;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import dev.neilmason.connect.test.greet.v1.SayHelloRequest;
import dev.neilmason.connect.testapp.GreetServiceImpl;
import io.grpc.BindableService;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.util.unit.DataSize;

import static org.assertj.core.api.Assertions.assertThat;

class ConnectFilterMaxMessageSizeTests {

	private static final MediaType APPLICATION_PROTO = MediaType.parseMediaType("application/proto");

	@Test
	void oversizedRequest_shouldReturn413WithResourceExhaustedCode() {
		List<BindableService> services = List.of(new GreetServiceImpl());
		ConnectServiceRegistry registry = new ConnectServiceRegistry(services);
		ConnectFilter filter = new ConnectFilter(registry, "/connect", DataSize.ofBytes(10).toBytes(), true,
				List.of("*"));
		WebTestClient webTestClient = WebTestClient.bindToWebHandler((exchange) -> exchange.getResponse().setComplete())
			.webFilter(filter)
			.build();

		SayHelloRequest request = SayHelloRequest.newBuilder().setName("a".repeat(100)).build();

		webTestClient.post()
			.uri("/connect/greet.v1.GreetService/SayHello")
			.contentType(APPLICATION_PROTO)
			.bodyValue(request.toByteArray())
			.exchange()
			.expectStatus()
			.isEqualTo(413)
			.expectBody()
			.jsonPath("$.code")
			.isEqualTo("resource_exhausted");
	}

	// Regression test for connectrpc-spring#<fix-issue>: the filter used to buffer the
	// whole request body (DataBufferUtils.join with no cap) before ever checking it
	// against
	// maxMessageSizeBytes, so an oversized body was fully materialized in memory before
	// being rejected. A body far larger than the limit, split into many small chunks,
	// proves
	// the fix: only a small prefix of chunks is ever consumed before the stream is
	// cancelled
	// and the request rejected -- not the whole 10,000-chunk body.
	@Test
	void oversizedRequest_isCancelledEarlyRatherThanFullyBuffered() {
		List<BindableService> services = List.of(new GreetServiceImpl());
		ConnectServiceRegistry registry = new ConnectServiceRegistry(services);
		long limitBytes = 100;
		ConnectFilter filter = new ConnectFilter(registry, "/connect", limitBytes, true, List.of("*"));

		int chunkSize = 16;
		int totalChunks = 10_000; // far more than needed to exceed the limit
		AtomicInteger chunksConsumed = new AtomicInteger(0);
		DefaultDataBufferFactory bufferFactory = new DefaultDataBufferFactory();
		byte[] chunkBytes = "x".repeat(chunkSize).getBytes(StandardCharsets.UTF_8);

		Flux<DataBuffer> body = Flux.range(0, totalChunks)
			.doOnNext((i) -> chunksConsumed.incrementAndGet())
			.map((i) -> bufferFactory.wrap(chunkBytes));

		MockServerHttpRequest request = MockServerHttpRequest.post("/connect/greet.v1.GreetService/SayHello")
			.contentType(APPLICATION_PROTO)
			.body(body);
		MockServerWebExchange exchange = MockServerWebExchange.from(request);

		StepVerifier.create(filter.filter(exchange, (ex) -> Mono.empty())).verifyComplete();

		assertThat(exchange.getResponse().getStatusCode()).isEqualTo(HttpStatus.CONTENT_TOO_LARGE);
		// A generous margin above limitBytes / chunkSize: proves early cancellation
		// (a small prefix of chunks) without pinning to join()'s exact internal buffering
		// behaviour.
		assertThat(chunksConsumed.get()).isLessThan(totalChunks / 10);
	}

}
