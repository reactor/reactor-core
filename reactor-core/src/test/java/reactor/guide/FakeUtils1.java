/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.guide;

import java.util.function.Function;

import reactor.core.publisher.Flux;

/**
 * @author Simon Baslé
 */
public class FakeUtils1 {

	public static final Function<? super Flux<String>, Flux<String>> applyFilters =
			f -> f.filter(s -> s.startsWith("s"));

}
