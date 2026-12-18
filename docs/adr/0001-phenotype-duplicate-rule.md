# Duplicate rule for a new phenotype annotation

`CreatePhenotype` rejects a new **Phenotype Annotation** with `AlreadyExists` when the strain already has an active one with the same phenotype, PubMed ID, environment, and assay. The service does not compare the note, because the note is free text. An empty environment or assay matches only an empty one. A repeat of the same import row thus fails and does not write a second copy.

## Considered Options

- **Phenotype and PubMed ID only.** This was the first rule. It rejected valid data that has a different environment, for example two rows of strain `cpnC-` for `DDPHENO:0000300` and PubMed ID `38378453`.
- **All members, with the note.** This rule accepts all existing data. We rejected this option, because a small change in the note text makes a duplicate look new.
- **No check.** We rejected this option, because a rerun of an import writes all of its rows a second time.

## Consequences

- The rule applies only to new writes. The active database has 23 sets of annotations that break this rule. In most of these sets, only the note is different. They stay unchanged. The curator did not yet decide if they stay separate or if their notes merge into one annotation.
- A new rule, for example one that also compares the note, needs a new ADR that replaces this one.
