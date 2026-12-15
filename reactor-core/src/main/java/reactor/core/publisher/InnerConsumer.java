/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import reactor.core.CoreSubscriber;
import reactor.core.Scannable;

/**
 *
 * A {@link InnerConsumer} is a {@link Scannable} {@link CoreSubscriber}.
 *
 * @param <I> input operator produced type
 *
 * @author Stephane Maldini
 */
interface InnerConsumer<I>
		extends CoreSubscriber<I>, Scannable {

}
