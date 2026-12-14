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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import dev.neilmason.connect.test.greet.v1.GreetServiceGrpc;
import dev.neilmason.connect.test.greet.v1.SayHelloResponse;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// Covers the non-happy-path behaviours a misbehaving (or racy, async) service implementation can
// trigger on this synthetic ServerCall: closing OK without ever sending a message, and sending more
// than one message for what must be a single unary response.
class SynthesizedServerCallTests {

	@Test
	void close_withOkStatusAndNoMessageSent_shouldFailFutureInsteadOfCompletingWithNull() {
		CompletableFuture<SayHelloResponse> future = new CompletableFuture<>();
		var call = new SynthesizedServerCall<>(GreetServiceGrpc.getSayHelloMethod(), future);

		call.close(Status.OK, new Metadata());

		assertThat(future).isCompletedExceptionally();
		assertThatThrownBy(future::get).rootCause()
			.isInstanceOf(StatusRuntimeException.class)
			.hasMessageContaining("sent no response message");
	}

	@Test
	void sendMessage_calledTwice_shouldThrowInsteadOfSilentlyOverwriting() {
		CompletableFuture<SayHelloResponse> future = new CompletableFuture<>();
		var call = new SynthesizedServerCall<>(GreetServiceGrpc.getSayHelloMethod(), future);
		SayHelloResponse first = SayHelloResponse.newBuilder().setGreeting("first").build();
		SayHelloResponse second = SayHelloResponse.newBuilder().setGreeting("second").build();

		call.sendMessage(first);

		assertThatThrownBy(() -> call.sendMessage(second)).isInstanceOf(IllegalStateException.class)
			.hasMessageContaining("More than one message sent");
	}

	@Test
	void close_withOkStatusAfterSendMessage_shouldCompleteFutureWithTheSentMessage()
			throws ExecutionException, InterruptedException {
		CompletableFuture<SayHelloResponse> future = new CompletableFuture<>();
		var call = new SynthesizedServerCall<>(GreetServiceGrpc.getSayHelloMethod(), future);
		SayHelloResponse response = SayHelloResponse.newBuilder().setGreeting("Hello, World!").build();

		call.sendMessage(response);
		call.close(Status.OK, new Metadata());

		assertThat(future.get()).isEqualTo(response);
	}

}
