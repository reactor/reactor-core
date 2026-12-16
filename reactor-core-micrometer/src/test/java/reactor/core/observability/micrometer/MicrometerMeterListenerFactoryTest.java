/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.observability.micrometer;

import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.simple.SimpleConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;

import reactor.core.observability.SignalListener;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Operators;
import reactor.util.context.Context;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

/**
 * @author Simon Baslé
 */
class MicrometerMeterListenerFactoryTest {

	@Test
	void configurationFromMono() {
		MicrometerMeterListenerConfiguration configuration = CUSTOM_FACTORY.initializePublisherState(Mono.just(1));

		assertThat(configuration.registry).as("registry").isSameAs(CUSTOM_REGISTRY);
		assertThat(configuration.isMono).as("isMono").isTrue();
		assertThat(configuration.commonTags).map(Object::toString).containsExactly("tag(type=Mono)");
	}

	@Test
	void configurationFromFlux() {
		MicrometerMeterListenerConfiguration configuration = CUSTOM_FACTORY.initializePublisherState(Flux.just(1, 2));

		assertThat(configuration.registry).as("registry").isSameAs(CUSTOM_REGISTRY);
		assertThat(configuration.isMono).as("isMono").isFalse();
		assertThat(configuration.commonTags).map(Object::toString).containsExactly("tag(type=Flux)");
	}

	@Test
	void configurationFromGenericPublisherIsRejected() {
		assertThatIllegalArgumentException()
			.isThrownBy(() -> CUSTOM_FACTORY.initializePublisherState(Operators::complete))
			.withMessage("MicrometerMeterListenerFactory must only be used via the tap operator / with a Flux or Mono");
	}

	@Test
	void createListenerOfTypeMicrometer() {
		Publisher<Integer> source = Mono.just(1);
		MicrometerMeterListenerConfiguration conf = CUSTOM_FACTORY.initializePublisherState(source);
		SignalListener<?> signalListener = CUSTOM_FACTORY.createListener(source, Context.empty(), conf);

		assertThat(signalListener).isInstanceOf(MicrometerMeterListener.class);
		assertThat(((MicrometerMeterListener<?>) signalListener).configuration).as("configuration").isSameAs(conf);
	}

	protected static final Clock CUSTOM_CLOCK = new Clock() {
		@Override
		public long wallTime() {
			return 0;
		}

		@Override
		public long monotonicTime() {
			return 0;
		}
	};
	protected static final SimpleMeterRegistry                    CUSTOM_REGISTRY = new SimpleMeterRegistry(SimpleConfig.DEFAULT, CUSTOM_CLOCK);
	protected static final MicrometerMeterListenerFactory<Object>
																  CUSTOM_FACTORY  = new MicrometerMeterListenerFactory<Object>(CUSTOM_REGISTRY);
}