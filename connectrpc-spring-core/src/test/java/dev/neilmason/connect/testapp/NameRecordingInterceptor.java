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

package dev.neilmason.connect.testapp;

import java.util.List;

import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;

// Appends its name to a shared list before delegating, like OrderRecordingInterceptor, but
// deliberately does NOT implement Ordered: this proves ordering is resolved from @Order on the
// @Bean factory method itself, not from the bean instance.
public class NameRecordingInterceptor implements ServerInterceptor {

	private final String name;

	private final List<String> invocationOrder;

	public NameRecordingInterceptor(String name, List<String> invocationOrder) {
		this.name = name;
		this.invocationOrder = invocationOrder;
	}

	@Override
	public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call, Metadata headers,
			ServerCallHandler<ReqT, RespT> next) {
		this.invocationOrder.add(this.name);
		return next.startCall(call, headers);
	}

}
