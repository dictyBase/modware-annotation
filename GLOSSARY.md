# Annotation

This context keeps curated annotations of dictyBase entries, for example strains.

## Language

**Phenotype Annotation**:
One observed phenotype of a strain, with one PubMed ID, an optional environment, an optional assay, and an optional note. A strain can have many of them.
_Avoid_: phenotype group, phenotype row

**Duplicate Phenotype Annotation**:
An active **Phenotype Annotation** of the same strain with the same phenotype, PubMed ID, environment, and assay as another one. The check ignores the note and the rank. An empty environment or assay matches only an empty one.
_Avoid_: duplicate phenotype, repeated phenotype
