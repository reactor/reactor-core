/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.scheduler;

/**
 * A marker interface that is detected on {@link Thread Threads} while executing Reactor
 * blocking APIs, resulting in these calls throwing an exception.
 * <p>
 * See {@link Schedulers#isInNonBlockingThread()}} and
 * {@link Schedulers#isNonBlockingThread(Thread)}
 *
 * @author Simon Baslé
 */
public interface NonBlocking { }
