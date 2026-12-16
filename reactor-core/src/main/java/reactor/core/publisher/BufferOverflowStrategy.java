/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

/**
 * Strategies to deal with overflow of a buffer during
 * {@link Flux#onBackpressureBuffer(int, BufferOverflowStrategy)
 * backpressure buffering}.
 *
 * @author Simon Baslé
 */
public enum BufferOverflowStrategy {

	/**
	 * Propagate an {@link IllegalStateException} when the buffer is full.
	 */
	ERROR,
	/**
	 * Drop the new element without propagating an error when the buffer is full.
	 */
	DROP_LATEST,
	/**
	 * When the buffer is full, remove the oldest element from it and offer the
	 * new element at the end instead. Do not propagate an error.
	 */
	DROP_OLDEST

}
