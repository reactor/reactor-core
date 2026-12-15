/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.function.Function;

import org.reactivestreams.Publisher;

/**
 * Utilities to avoid vararg array copying overhead when relaying vararg parameters
 * to underlying Java methods from their corresponding Kotlin functions.
 * <p>
 * When <a href="https://youtrack.jetbrains.com/issue/KT-17043">this</a> issue is
 * resolved, uses of these bridge methods can be removed.
 *
 * @author DoHyung Kim
 * @since 3.1
 */
final class MonoBridges {

    static <R> Mono<R> zip(Function<? super Object[], ? extends R> combinator, Mono<?>[] monos) {
        return Mono.zip(combinator, monos);
    }

    static Mono<Void> when(Publisher<?>[] sources) {
        return Mono.when(sources);
    }
}
