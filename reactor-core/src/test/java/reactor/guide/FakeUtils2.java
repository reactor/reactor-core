/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.guide;

import java.util.function.Function;

import reactor.core.publisher.Flux;
import reactor.util.function.Tuple2;

/**
 * @author Simon Baslé
 */
public class FakeUtils2 {

	public static final Function<? super Flux<String>, Flux<Tuple2<Long, String>>> enrichUser =
			f -> f.elapsed();

}
