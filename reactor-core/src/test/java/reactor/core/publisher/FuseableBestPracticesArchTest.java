/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import org.junit.jupiter.api.Test;

import reactor.core.CoreSubscriber;
import reactor.core.Fuseable;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static org.assertj.core.api.Assertions.assertThat;

class FuseableBestPracticesArchTest {

	static JavaClasses OPERATOR_CLASSES = new ClassFileImporter()
			.withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
			.withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_JARS)
			.importPackages("reactor.core.publisher");

	@Test
	void smokeTestWhereClassesLoaded() {
		assertThat(OPERATOR_CLASSES).isNotEmpty();
	}

	@Test
	void coreFuseableSubscribersShouldNotExtendNonFuseableOnNext() {
		classes()
				.that().implement(CoreSubscriber.class)
				.and().doNotHaveModifier(JavaModifier.ABSTRACT)
				.and().areAssignableTo(Fuseable.QueueSubscription.class)
				.should(new ArchCondition<JavaClass>("have onNext defined in a Fuseable-compatible way") {
					@Override
					public void check(JavaClass item, ConditionEvents events) {
						boolean overridesMethod = item
								.getAllMethods()
								.stream()
								.filter(it -> "onNext".equals(it.getName()))
								.anyMatch(it -> it.getOwner().isAssignableTo(Fuseable.QueueSubscription.class));

						if (!overridesMethod) {
							events.add(SimpleConditionEvent.violated(
									item,
									item.getFullName() + item.getSourceCodeLocation() + ": onNext(T) is not overridden from a QueueSubscription implementation"
							));
						}
					}
				})
				.check(OPERATOR_CLASSES);
	}
}
