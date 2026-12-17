/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import org.junit.jupiter.api.Test;

import reactor.core.publisher.FluxSink;
import reactor.core.publisher.MonoSink;
import reactor.core.publisher.SynchronousSink;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.assertj.core.api.Assertions.assertThat;

class ContextBestPracticesArchTest {

	static JavaClasses CORE_SUBSCRIBER_CLASSES = new ClassFileImporter()
			.withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
			.withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_JARS)
			.importPackagesOf(CoreSubscriber.class);

	@Test
	void smokeTestWhereClassesLoaded() {
		assertThat(CORE_SUBSCRIBER_CLASSES).isNotEmpty();
	}

	@Test
	void corePublishersShouldNotUseDefaultCurrentContext() {
		classes()
				.that().implement(CoreSubscriber.class)
				.and().doNotHaveModifier(JavaModifier.ABSTRACT)
				.should(new ArchCondition<JavaClass>("not use the default currentContext()") {
					@Override
					public void check(JavaClass item, ConditionEvents events) {
						boolean overridesMethod = item
								.getAllMethods()
								.stream()
								.filter(it -> "currentContext".equals(it.getName()))
								.filter(it -> it.getRawParameterTypes().isEmpty())
								.anyMatch(it -> !it.getOwner().isEquivalentTo(CoreSubscriber.class));

						if (!overridesMethod) {
							events.add(SimpleConditionEvent.violated(
									item,
									item.getFullName() + item.getSourceCodeLocation() + ": currentContext() is not overridden"
							));
						}
					}
				})
				.check(CORE_SUBSCRIBER_CLASSES);
	}

	@Test
	void oldSinksShouldNotUseDefaultCurrentContext() {
		classes()
			.that().implement(SynchronousSink.class)
			.or().implement(FluxSink.class)
			.or().implement(MonoSink.class)
			.and().doNotHaveModifier(JavaModifier.ABSTRACT)
			.should(new ArchCondition<JavaClass>("not use the default contextView()") {
				@Override
				public void check(JavaClass item, ConditionEvents events) {
					boolean overridesMethod = item
						.getAllMethods()
						.stream()
						.filter(it -> "contextView".equals(it.getName()))
						.filter(it -> it.getRawParameterTypes().isEmpty())
						.anyMatch(it -> !it.getOwner().isEquivalentTo(SynchronousSink.class)
							&& !it.getOwner().isEquivalentTo(FluxSink.class)
							&& !it.getOwner().isEquivalentTo(MonoSink.class)
						);

					if (!overridesMethod) {
						events.add(SimpleConditionEvent.violated(
							item,
							item.getFullName() + item.getSourceCodeLocation() + ": contextView() is not overridden"
						));
					}
				}
			})
			.check(CORE_SUBSCRIBER_CLASSES);
	}
}
