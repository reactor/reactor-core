/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.test.subscriber;

import reactor.core.Fuseable;

/**
 * Simple interface for a {@link reactor.core.Fuseable.ConditionalSubscriber} variant of the
 * {@link TestSubscriber}.
 *
 * @author Simon Baslé
 */
public interface ConditionalTestSubscriber<T> extends TestSubscriber<T>, Fuseable.ConditionalSubscriber<T> {

}
