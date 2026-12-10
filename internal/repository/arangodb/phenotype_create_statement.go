package arangodb

const (
	// phenotypeDuplicateQ counts the active phenotype annotations of
	// @entry_id that share a rank with an active pubmed id annotation of the
	// same value. The phenotype member and the reference member come from
	// @members.
	phenotypeDuplicateQ = `
		LET pheno = FIRST(@members[* FILTER CURRENT.ontology == @phenotype_ontology])
		LET ref = FIRST(@members[* FILTER CURRENT.tag == @reference_tag])
		LET dups = (
			FOR ann IN @@anno_collection
				FILTER ann.entry_id == @entry_id
				FILTER ann.is_obsolete == false
				FOR pe IN @@anno_cv_collection
					FILTER pe._from == ann._id
					FILTER pe._to == pheno.cvtid
					FOR rann IN @@anno_collection
						FILTER rann.entry_id == @entry_id
						FILTER rann.rank == ann.rank
						FILTER rann.is_obsolete == false
						FILTER rann.value == ref.value
						FOR re IN @@anno_cv_collection
							FILTER re._from == rann._id
							FILTER re._to == ref.cvtid
							LIMIT 1
							RETURN 1
		)
		RETURN LENGTH(dups)
	`

	// phenotypeRankQ returns 1 more than the highest active rank of
	// @entry_id for a member term or a term of @rank_ontologies, or 0.
	phenotypeRankQ = `
		LET onto_graphs = (
			FOR cv IN @@cv_collection
				FILTER cv.metadata.namespace IN @rank_ontologies
				RETURN cv._id
		)
		LET ranks = (
			FOR ann IN @@anno_collection
				FILTER ann.entry_id == @entry_id
				FILTER ann.is_obsolete == false
				FOR e IN @@anno_cv_collection
					FILTER e._from == ann._id
					FILTER e._to IN @members[*].cvtid
						OR DOCUMENT(e._to).graph_id IN onto_graphs
					RETURN ann.rank
		)
		RETURN LENGTH(ranks) == 0 ? 0 : MAX(ranks) + 1
	`

	// phenotypeInsertQ writes the members, their term edges, and one group
	// at @rank. The result decodes into model.AnnoGroup.
	phenotypeInsertQ = `
		LET docs = (
			FOR m IN @members
				INSERT {
					value: m.value,
					editable_value: "",
					created_by: @created_by,
					entry_id: @entry_id,
					rank: @rank,
					is_obsolete: false,
					version: 1,
					created_at: DATE_ISO8601(DATE_NOW())
				} INTO @@anno_collection
				RETURN MERGE(NEW, {
					cvtid: m.cvtid,
					ontology: m.ontology,
					tag: m.tag,
					tag_id: m.tag_id
				})
		)
		LET edges = (
			FOR d IN docs
				INSERT { _from: d._id, _to: d.cvtid } INTO @@anno_cv_collection
				RETURN NEW._key
		)
		LET grp = FIRST(
			INSERT {
				created_at: DATE_ISO8601(DATE_NOW()),
				updated_at: DATE_ISO8601(DATE_NOW()),
				group: docs[*]._key
			} INTO @@anno_group_collection
			RETURN NEW
		)
		RETURN {
			group_id: grp._key,
			created_at: grp.created_at,
			updated_at: grp.updated_at,
			annotations: docs
		}
	`
)
