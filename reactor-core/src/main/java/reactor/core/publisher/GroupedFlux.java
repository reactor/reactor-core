/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

/**
 * Represents a sequence of events which has an associated key.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public abstract class GroupedFlux<K, V> extends Flux<V> {

	/**
	 * Return the key of the {@link GroupedFlux}.
	 * @return the key
	 */
	public abstract K key();
}
