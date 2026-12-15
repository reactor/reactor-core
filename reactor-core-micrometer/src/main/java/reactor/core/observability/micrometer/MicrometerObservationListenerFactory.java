/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.observability.micrometer;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;

import reactor.core.observability.SignalListener;
import reactor.core.observability.SignalListenerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.context.ContextView;

import java.util.function.Function;

/**
 * A {@link SignalListenerFactory} for {@link MicrometerObservationListener}.
 *
 * @author Simon Baslé
 */
class MicrometerObservationListenerFactory<T> implements SignalListenerFactory<T, MicrometerObservationListenerConfiguration> {

	final ObservationRegistry registry;
	@Nullable final Function<ObservationRegistry, Observation> observationSupplier;

	public MicrometerObservationListenerFactory(ObservationRegistry registry) {
		this(registry, null);
	}

	public MicrometerObservationListenerFactory(ObservationRegistry registry,
			@Nullable Function<ObservationRegistry, Observation> observationSupplier) {
		this.registry = registry;
		this.observationSupplier = observationSupplier;
	}

	@Override
	public MicrometerObservationListenerConfiguration initializePublisherState(Publisher<? extends T> source) {
		if (source instanceof Mono) {
			return MicrometerObservationListenerConfiguration.fromMono((Mono<?>) source, this.registry);
		}
		else if (source instanceof Flux) {
			return MicrometerObservationListenerConfiguration.fromFlux((Flux<?>) source, this.registry);
		}
		else {
			throw new IllegalArgumentException("MicrometerObservationListenerFactory must only be used via the tap operator / with a Flux or Mono");
		}
	}

	@Override
	public SignalListener<T> createListener(Publisher<? extends T> source, ContextView listenerContext,
											MicrometerObservationListenerConfiguration publisherContext) {
		return new MicrometerObservationListener<>(listenerContext, publisherContext, observationSupplier);
	}
}
