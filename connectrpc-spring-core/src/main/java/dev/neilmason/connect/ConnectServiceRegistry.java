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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import io.grpc.BindableService;
import io.grpc.MethodDescriptor;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerMethodDefinition;
import io.grpc.ServerServiceDefinition;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.jspecify.annotations.Nullable;

import org.springframework.context.ApplicationContext;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;

/**
 * Indexes a set of {@link BindableService} beans by their Connect protocol method path
 * ({@code package.Service/MethodName}), so {@link ConnectFilter} can look up the real
 * {@link ServerMethodDefinition} for an incoming request.
 *
 * @author Neil Mason
 */
public class ConnectServiceRegistry {

	private static final Log logger = LogFactory.getLog(ConnectServiceRegistry.class);

	private final Map<String, MethodEntry> methods = new ConcurrentHashMap<>();

	/**
	 * Creates a registry indexing {@code services}, with no interceptors applied.
	 * @param services the services to index
	 */
	public ConnectServiceRegistry(List<BindableService> services) {
		this(services, List.of());
	}

	// Mirrors spring-grpc-core's DefaultGrpcServiceConfigurer: discovers beans annotated
	// @GlobalConnectInterceptor, filters to actual ServerInterceptor instances (silently
	// skipping
	// any that aren't -- validating bean shape isn't this library's job), and sorts them
	// respecting
	// @Order/Ordered via AnnotationAwareOrderComparator, the same utility Spring's real
	// implementation uses for this.
	/**
	 * Creates a registry indexing {@code services}, wrapping each with every
	 * {@link GlobalConnectInterceptor}-annotated {@link ServerInterceptor} bean found in
	 * {@code applicationContext}.
	 * @param services the services to index
	 * @param applicationContext the context to discover global interceptor beans from
	 */
	public ConnectServiceRegistry(List<BindableService> services, ApplicationContext applicationContext) {
		this(services, findGlobalInterceptors(applicationContext));
	}

	private ConnectServiceRegistry(List<BindableService> services, List<ServerInterceptor> interceptors) {
		for (BindableService service : services) {
			ServerServiceDefinition definition = service.bindService();
			// interceptForward wraps the definition so each interceptor's interceptCall()
			// runs (in
			// order) before the underlying ServerCallHandler -- the same handler
			// ConnectFilter drives
			// via SynthesizedServerCall -- ever sees the call.
			if (!interceptors.isEmpty()) {
				definition = ServerInterceptors.interceptForward(definition, interceptors);
			}
			for (ServerMethodDefinition<?, ?> methodDef : definition.getMethods()) {
				MethodDescriptor<?, ?> descriptor = methodDef.getMethodDescriptor();
				// This filter (and SynthesizedServerCall) only ever drives one request
				// message through one handler and waits for one response -- there's no
				// support for a streaming ServerCall.Listener contract. Dispatching a
				// streaming method (e.g. grpc.health.v1.Health/Watch, reachable through
				// this
				// library's own autoconfigured health endpoint) as if it were unary hangs
				// the request and leaks the handler's watcher, so such methods are
				// excluded
				// from the registry entirely: callers get a clean "unimplemented"
				// instead.
				if (descriptor.getType() != MethodDescriptor.MethodType.UNARY) {
					logger.warn("Not registering " + descriptor.getFullMethodName() + ": method type "
							+ descriptor.getType() + " is not supported by this unary-only Connect transport");
					continue;
				}
				// fullMethodName is "package.Service/MethodName"
				this.methods.put(descriptor.getFullMethodName(), new MethodEntry(methodDef, descriptor));
			}
		}
	}

	// Mirrors spring-grpc-core's DefaultGrpcServiceConfigurer ordering, but resolves
	// @Order via ApplicationContext.findAnnotationOnBean() rather than
	// AnnotationAwareOrderComparator.sort() on the raw bean instances: the latter has no
	// access to a @Bean factory method's annotations, so @Order on a
	// @GlobalConnectInterceptor @Bean method (exactly where this library's own Javadoc
	// documents it) was silently ignored.
	private static List<ServerInterceptor> findGlobalInterceptors(ApplicationContext applicationContext) {
		Map<String, Object> beansByName = applicationContext.getBeansWithAnnotation(GlobalConnectInterceptor.class);
		List<Map.Entry<String, ServerInterceptor>> interceptors = new ArrayList<>();
		beansByName.forEach((name, bean) -> {
			if (bean instanceof ServerInterceptor serverInterceptor) {
				interceptors.add(Map.entry(name, serverInterceptor));
			}
		});
		interceptors
			.sort(Comparator.comparingInt((entry) -> orderOf(applicationContext, entry.getKey(), entry.getValue())));
		return interceptors.stream().map(Map.Entry::getValue).toList();
	}

	private static int orderOf(ApplicationContext applicationContext, String beanName, ServerInterceptor interceptor) {
		if (interceptor instanceof Ordered ordered) {
			return ordered.getOrder();
		}
		Order order = applicationContext.findAnnotationOnBean(beanName, Order.class);
		return (order != null) ? order.value() : Ordered.LOWEST_PRECEDENCE;
	}

	/**
	 * Looks up the method registered for a given service and method name.
	 * @param serviceName the fully-qualified gRPC service name, e.g.
	 * {@code greeting.v1.GreetingService}
	 * @param methodName the method name, e.g. {@code Greet}
	 * @return the matching entry, or {@code null} if no such method is registered
	 */
	public @Nullable MethodEntry lookup(String serviceName, String methodName) {
		return this.methods.get(serviceName + "/" + methodName);
	}

	/**
	 * Holds the real {@link ServerMethodDefinition} so dispatch can invoke through its
	 * {@link io.grpc.ServerCallHandler} (the same handler a real gRPC server would use),
	 * rather than reaching into the service implementation via reflection.
	 *
	 * @param methodDefinition the method's real gRPC definition, interceptors already
	 * applied
	 * @param descriptor the method's descriptor, used for request/response marshalling
	 */
	public record MethodEntry(ServerMethodDefinition<?, ?> methodDefinition, MethodDescriptor<?, ?> descriptor) {
	}

}
