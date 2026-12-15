/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.util.context;

import java.util.Map;
import java.util.function.Predicate;

import io.micrometer.context.ContextAccessor;
import org.jspecify.annotations.Nullable;

/**
 * A {@code ContextAccessor} to enable reading values from a Reactor
 * {@link ContextView} and writing values to {@link Context}.
 * <p>
 * Please note that this public class implements the {@code libs.micrometer.contextPropagation}
 * SPI library, which is an optional dependency.
 *
 * @author Rossen Stoyanchev
 * @author Simon Baslé
 * @since 3.5.0
 */
public final class ReactorContextAccessor implements ContextAccessor<ContextView, Context> {

	@Override
	public Class<? extends ContextView> readableType() {
		return ContextView.class;
	}

	@Override
	public void readValues(ContextView source, Predicate<Object> keyPredicate, Map<Object, Object> target) {
		source.forEach((k, v) -> {
			if (keyPredicate.test(k)) {
				target.put(k, v);
			}
		});
	}

	@Override
	public <T> @Nullable T readValue(ContextView sourceContext, Object key) {
		return sourceContext.getOrDefault(key, null);
	}

	@Override
	public Class<? extends Context> writeableType() {
		return Context.class;
	}

	@Override
	public Context writeValues(Map<Object, Object> source, Context target) {
		return target.putAllMap(source);
	}
}
