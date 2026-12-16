/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;
import reactor.core.Fuseable;
import reactor.util.function.Tuple2;
import reactor.util.function.Tuples;

/**
 * An operator that just bears a name or a set of tags, which can be retrieved via the
 * {@link Attr#TAGS TAGS}
 * attribute.
 *
 * @author Stephane Maldini
 */
final class MonoName<T> extends InternalMonoOperator<T, T> {

	final @Nullable String name;

	final @Nullable List<Tuple2<String, String>> tagsWithDuplicates;

	@SuppressWarnings("unchecked")
	static <T> Mono<T> createOrAppend(Mono<T> source, String name) {
		Objects.requireNonNull(name, "name");

		if (source instanceof MonoName) {
			MonoName<T> s = (MonoName<T>) source;
			return new MonoName<>(s.source, name, s.tagsWithDuplicates);
		}
		if (source instanceof MonoNameFuseable) {
			MonoNameFuseable<T> s = (MonoNameFuseable<T>) source;
			return new MonoNameFuseable<>(s.source, name, s.tagsWithDuplicates);
		}
		if (source instanceof Fuseable) {
			return new MonoNameFuseable<>(source, name, null);
		}
		return new MonoName<>(source, name, null);
	}

	static <T> Mono<T> createOrAppend(Mono<T> source, String tagName, String tagValue) {
		Objects.requireNonNull(tagName, "tagName");
		Objects.requireNonNull(tagValue, "tagValue");

		Tuple2<String, String> newTag = Tuples.of(tagName, tagValue);

		if (source instanceof MonoName) {
			MonoName<T> s = (MonoName<T>) source;
			List<Tuple2<String, String>> tags;
			if(s.tagsWithDuplicates != null) {
				tags = new LinkedList<>(s.tagsWithDuplicates);
				tags.add(newTag);
			}
			else {
				tags = Collections.singletonList(newTag);
			}
			return new MonoName<>(s.source, s.name, tags);
		}
		if (source instanceof MonoNameFuseable) {
			MonoNameFuseable<T> s = (MonoNameFuseable<T>) source;
			List<Tuple2<String, String>> tags;
			if (s.tagsWithDuplicates != null) {
				tags = new LinkedList<>(s.tagsWithDuplicates);
				tags.add(newTag);
			}
			else {
				tags = Collections.singletonList(newTag);
			}
			return new MonoNameFuseable<>(s.source, s.name, tags);
		}
		if (source instanceof Fuseable) {
			return new MonoNameFuseable<>(source, null, Collections.singletonList(newTag));
		}
		return new MonoName<>(source, null, Collections.singletonList(newTag));
	}

	MonoName(Mono<? extends T> source,
			@Nullable String name,
			@Nullable List<Tuple2<String, String>> tags) {
		super(source);
		this.name = name;
		this.tagsWithDuplicates = tags;
	}

	@Override
	public CoreSubscriber<? super T> subscribeOrReturn(CoreSubscriber<? super T> actual) {
		return actual;
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.NAME) {
			return name;
		}

		if (key == Attr.TAGS && tagsWithDuplicates != null) {
			return tagsWithDuplicates.stream();
		}

		if (key == Attr.RUN_STYLE) {
		    return Attr.RunStyle.SYNC;
		}

		return super.scanUnsafe(key);
	}


}
