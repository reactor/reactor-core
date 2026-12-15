/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.guide;

import reactor.core.publisher.Flux;

/**
 * @author Simon Baslé
 */
public class FakeRepository {

	public static Flux<String> findAllUserByName(Flux<String> source) {
		return source.map(s -> { throw new IllegalStateException("boom"); })
		             .map(s -> s + "-user");
	}

}
