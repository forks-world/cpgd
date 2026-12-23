/*-------------------------------------------------------------------------
 *
 * pagestore_memtable.c
 *	  Mutable staging of recent page versions, flushed into image layers.
 *	  See pagestore_memtable.h.
 *
 *-------------------------------------------------------------------------
 */
#include <stdlib.h>
#include <string.h>

#include "pagestore_memtable.h"

typedef struct MemEnt
{
	uint32_t	timeline;
	PsKey		key;
	uint32_t	block;
	uint64_t	lsn;
	uint64_t	admission_seq;
	unsigned char *page;		/* owned copy, page_size bytes */
	uint32_t	slab_idx;		/* slab index owning page */
	uint32_t	slab_slot;		/* page slot within slabs[slab_idx] */
	uint64_t	growth_lsn;
	uint64_t	order_id;
	uint64_t	seg_off;
	uint64_t	append_seq;
	uint32_t	seg_id;
	uint32_t	flags;
} MemEnt;

typedef struct MemSlab
{
	unsigned char *buf;
	uint32_t	cap;			/* capacity in pages */
	uint32_t	used;			/* pages allocated from this slab */
} MemSlab;

struct PsMemtable
{
	uint32_t	page_size;
	uint32_t	threshold;
	uint32_t	slab_pages;		/* pages per slab chunk */
	MemEnt	   *ents;
	uint32_t	n;
	uint32_t	cap;
	MemSlab    *slabs;
	uint32_t	nslabs;
	uint32_t	slabs_cap;
	uint64_t	next_append_seq;
};

PsMemtable *
ps_memtable_create(uint32_t page_size, uint32_t threshold)
{
	PsMemtable *mt = calloc(1, sizeof(*mt));

	if (!mt)
		return NULL;
	mt->page_size = page_size;
	mt->threshold = threshold ? threshold : 1;
	mt->slab_pages = mt->threshold > 512 ? 512 : mt->threshold;
	return mt;
}

static unsigned char *
alloc_slab_page(PsMemtable *mt, uint32_t *out_slab, uint32_t *out_slot)
{
	MemSlab    *sl;
	uint32_t	sidx;
	uint32_t	slot;

	if (mt->nslabs > 0)
	{
		sidx = mt->nslabs - 1;
		sl = &mt->slabs[sidx];
		if (sl->used < sl->cap)
		{
			slot = sl->used++;
			*out_slab = sidx;
			*out_slot = slot;
			return sl->buf + (size_t) slot * mt->page_size;
		}
	}
	if (mt->nslabs == mt->slabs_cap)
	{
		uint32_t	newcap = mt->slabs_cap ? mt->slabs_cap * 2 : 4;
		MemSlab    *ns = realloc(mt->slabs, (size_t) newcap * sizeof(MemSlab));

		if (!ns)
			return NULL;
		mt->slabs = ns;
		mt->slabs_cap = newcap;
	}
	sidx = mt->nslabs;
	sl = &mt->slabs[sidx];
	sl->buf = malloc((size_t) mt->slab_pages * mt->page_size);
	if (!sl->buf)
		return NULL;
	sl->cap = mt->slab_pages;
	sl->used = 1;
	mt->nslabs++;
	*out_slab = sidx;
	*out_slot = 0;
	return sl->buf;
}

static void
free_pages(PsMemtable *mt)
{
	/* Retain the first slab warm for zero-alloc reuse across flushes. */
	for (uint32_t i = 1; i < mt->nslabs; i++)
		free(mt->slabs[i].buf);
	if (mt->nslabs > 0)
	{
		mt->slabs[0].used = 0;
		mt->nslabs = 1;
	}
	mt->n = 0;
}

void
ps_memtable_clear(PsMemtable *mt)
{
	if (!mt)
		return;
	free_pages(mt);
}

void
ps_memtable_destroy(PsMemtable *mt)
{
	if (!mt)
		return;
	for (uint32_t i = 0; i < mt->nslabs; i++)
		free(mt->slabs[i].buf);
	free(mt->slabs);
	free(mt->ents);
	free(mt);
}

int
ps_memtable_put(PsMemtable *mt, uint32_t timeline, const PsKey *key,
				uint32_t block, uint64_t lsn, const void *page,
				uint64_t admission_seq,
				uint64_t growth_lsn, uint64_t order_id,
				uint32_t seg_id, uint64_t seg_off, uint32_t flags)
{
	MemEnt	   *e;
	unsigned char *copy;
	uint32_t	slab_idx = 0;
	uint32_t	slab_slot = 0;

	if (mt->n == mt->cap)
	{
		uint32_t	newcap = mt->cap ? mt->cap * 2 : 64;
		MemEnt	   *ne = realloc(mt->ents, (size_t) newcap * sizeof(MemEnt));

		if (!ne)
			return -1;
		mt->ents = ne;
		mt->cap = newcap;
	}
	copy = alloc_slab_page(mt, &slab_idx, &slab_slot);
	if (!copy)
		return -1;
	memcpy(copy, page, mt->page_size);

	e = &mt->ents[mt->n++];
	e->timeline = timeline;
	e->key = *key;
	e->block = block;
	e->lsn = lsn;
	e->admission_seq = admission_seq;
	e->page = copy;
	e->slab_idx = slab_idx;
	e->slab_slot = slab_slot;
	e->growth_lsn = growth_lsn;
	e->order_id = order_id;
	e->seg_off = seg_off;
	e->append_seq = mt->next_append_seq++;
	e->seg_id = seg_id;
	e->flags = flags;
	return 0;
}

uint32_t
ps_memtable_count(const PsMemtable *mt)
{
	return mt->n;
}

uint32_t
ps_memtable_threshold(const PsMemtable *mt)
{
	return mt ? mt->threshold : 0;
}

uint32_t
ps_memtable_room(const PsMemtable *mt)
{
	if (!mt || mt->n >= mt->threshold)
		return 0;
	return mt->threshold - mt->n;
}

uint32_t
ps_memtable_slab_count(const PsMemtable *mt)
{
	return mt ? mt->nslabs : 0;
}

size_t
ps_memtable_slab_bytes(const PsMemtable *mt)
{
	size_t		total = 0;

	if (!mt)
		return 0;
	for (uint32_t i = 0; i < mt->nslabs; i++)
		total += (size_t) mt->slabs[i].cap * mt->page_size;
	return total;
}

int
ps_memtable_full(const PsMemtable *mt)
{
	return mt->n >= mt->threshold;
}

int
ps_memtable_has_timeline(const PsMemtable *mt, uint32_t timeline)
{
	if (mt == NULL)
		return 0;
	for (uint32_t i = 0; i < mt->n; i++)
		if (mt->ents[i].timeline == timeline)
			return 1;
	return 0;
}

static int
ent_slab_pos_cmp(const void *pa, const void *pb)
{
	const MemEnt *a = (const MemEnt *) pa;
	const MemEnt *b = (const MemEnt *) pb;

	if (a->slab_idx != b->slab_idx)
		return a->slab_idx < b->slab_idx ? -1 : 1;
	if (a->slab_slot != b->slab_slot)
		return a->slab_slot < b->slab_slot ? -1 : 1;
	return 0;
}

static int
ent_append_seq_cmp(const void *pa, const void *pb)
{
	uint64_t	a = ((const MemEnt *) pa)->append_seq;
	uint64_t	b = ((const MemEnt *) pb)->append_seq;

	return a < b ? -1 : (a > b ? 1 : 0);
}

void
ps_memtable_discard_timeline(PsMemtable *mt, uint32_t timeline)
{
	uint32_t	out = 0;
	uint32_t	dst_slab = 0;
	uint32_t	dst_slot = 0;

	if (mt == NULL)
		return;
	for (uint32_t i = 0; i < mt->n; i++)
	{
		if (mt->ents[i].timeline == timeline)
			continue;
		if (out != i)
			mt->ents[out] = mt->ents[i];
		out++;
	}
	if (out == mt->n)
		return;
	mt->n = out;
	if (mt->n == 0)
	{
		free_pages(mt);
		return;
	}

	/*
	 * Compact surviving pages downward into slabs[0..] in-place (zero heap
	 * allocations) and free excess trailing slabs.  Sorting surviving entries
	 * by (slab_idx, slab_slot) ascending guarantees that every destination
	 * slot is at or strictly before its source slot and strictly before all
	 * uncopied surviving entries, even if an earlier failed flush qsort()'d
	 * mt->ents out of allocation order.
	 */
	qsort(mt->ents, mt->n, sizeof(MemEnt), ent_slab_pos_cmp);
	for (uint32_t k = 0; k < mt->n; k++)
	{
		unsigned char *dst_ptr;

		while (dst_slot == mt->slabs[dst_slab].cap)
		{
			mt->slabs[dst_slab].used = mt->slabs[dst_slab].cap;
			dst_slab++;
			dst_slot = 0;
		}
		dst_ptr = mt->slabs[dst_slab].buf + (size_t) dst_slot * mt->page_size;
		if (mt->ents[k].slab_idx != dst_slab || mt->ents[k].slab_slot != dst_slot)
		{
			memmove(dst_ptr, mt->ents[k].page, mt->page_size);
			mt->ents[k].page = dst_ptr;
			mt->ents[k].slab_idx = dst_slab;
			mt->ents[k].slab_slot = dst_slot;
		}
		dst_slot++;
	}
	mt->slabs[dst_slab].used = dst_slot;
	for (uint32_t s = dst_slab + 1; s < mt->nslabs; s++)
		free(mt->slabs[s].buf);
	mt->nslabs = dst_slab + 1;

	/* Restore append_seq order so ps_memtable_lookup() tie-breaking stays exact. */
	qsort(mt->ents, mt->n, sizeof(MemEnt), ent_append_seq_cmp);
}

int
ps_memtable_lookup(const PsMemtable *mt, uint32_t timeline, const PsKey *key,
				   uint32_t block, uint64_t read_lsn, uint64_t read_seq,
				   uint64_t *out_lsn, uint64_t *out_seq, void *out)
{
	const MemEnt *best = NULL;

	for (uint32_t i = 0; i < mt->n; i++)
	{
		const MemEnt *e = &mt->ents[i];

		if (e->timeline != timeline || e->block != block)
			continue;
		if (e->key.spcOid != key->spcOid || e->key.dbOid != key->dbOid ||
			e->key.relNumber != key->relNumber || e->key.forkNum != key->forkNum ||
			e->key.klass != key->klass)
			continue;
		if (e->lsn <= read_lsn &&
			(e->lsn < read_lsn || read_seq == 0 || e->admission_seq == 0 ||
			 e->admission_seq <= read_seq) &&
			(!best || e->lsn > best->lsn ||
			 (e->lsn == best->lsn && e->admission_seq >= best->admission_seq)))
			best = e;
	}
	if (!best)
		return 0;
	memcpy(out, best->page, mt->page_size);
	if (out_lsn)
		*out_lsn = best->lsn;
	if (out_seq)
		*out_seq = best->admission_seq;
	return 1;
}

static int
ent_timeline_cmp(const void *pa, const void *pb)
{
	uint32_t	a = ((const MemEnt *) pa)->timeline;
	uint32_t	b = ((const MemEnt *) pb)->timeline;

	if (a != b)
		return a < b ? -1 : 1;
	return ((const MemEnt *) pa)->append_seq < ((const MemEnt *) pb)->append_seq ? -1 :
		(((const MemEnt *) pa)->append_seq > ((const MemEnt *) pb)->append_seq ? 1 : 0);
}

int
ps_memtable_build_layers(PsMemtable *mt, PsAllocLayerId alloc, void *ctx,
						 PsLayerDesc **out_descs, uint32_t *out_count)
{
	uint32_t	i = 0;
	PsLayerDesc *descs = NULL;
	uint32_t	ndescs = 0;
	uint32_t	cap = 0;

	*out_descs = NULL;
	*out_count = 0;
	if (!mt || mt->n == 0)
		return 0;

	qsort(mt->ents, mt->n, sizeof(MemEnt), ent_timeline_cmp);

	while (i < mt->n)
	{
		uint32_t	tl = mt->ents[i].timeline;
		uint32_t	j = i;
		uint32_t	m;
		PsImgRec   *recs;
		PsLayerDesc desc;
		uint64_t	layer_id;

		while (j < mt->n && mt->ents[j].timeline == tl)
			j++;
		m = j - i;

		if (ndescs == cap)
		{
			uint32_t	newcap = cap ? cap * 2 : 4;
			PsLayerDesc *nd = realloc(descs, (size_t) newcap * sizeof(PsLayerDesc));

			if (!nd)
			{
				*out_descs = descs;
				*out_count = ndescs;
				return -1;
			}
			descs = nd;
			cap = newcap;
		}

		recs = malloc((size_t) m * sizeof(PsImgRec));
		if (!recs)
		{
			*out_descs = descs;
			*out_count = ndescs;
			return -1;
		}
		for (uint32_t r = 0; r < m; r++)
		{
			recs[r].key = mt->ents[i + r].key;
			recs[r].block = mt->ents[i + r].block;
			recs[r].lsn = mt->ents[i + r].lsn;
			recs[r].admission_seq = mt->ents[i + r].admission_seq;
			recs[r].page = mt->ents[i + r].page;
			recs[r].growth_lsn = mt->ents[i + r].growth_lsn;
			recs[r].order_id = mt->ents[i + r].order_id;
			recs[r].seg_off = mt->ents[i + r].seg_off;
			recs[r].seg_id = mt->ents[i + r].seg_id;
			recs[r].flags = mt->ents[i + r].flags;
		}

		layer_id = alloc(ctx);
		if (ps_image_layer_write(layer_id, tl, recs, m, mt->page_size,
								 &desc) != 0)
		{
			free(recs);
			*out_descs = descs;
			*out_count = ndescs;
			return -1;
		}
		free(recs);
		descs[ndescs++] = desc;
		i = j;
	}

	*out_descs = descs;
	*out_count = ndescs;
	return 0;
}

int
ps_memtable_flush(PsMemtable *mt, PsAllocLayerId alloc, PsOnLayer on_layer,
				  void *ctx)
{
	uint32_t	i = 0;

	if (mt->n == 0)
		return 0;

	/* group by timeline: sort, then emit one image layer per run */
	qsort(mt->ents, mt->n, sizeof(MemEnt), ent_timeline_cmp);

	while (i < mt->n)
	{
		uint32_t	tl = mt->ents[i].timeline;
		uint32_t	j = i;
		uint32_t	m;
		PsImgRec   *recs;
		PsLayerDesc desc;
		uint64_t	layer_id;

		while (j < mt->n && mt->ents[j].timeline == tl)
			j++;
		m = j - i;

		recs = malloc((size_t) m * sizeof(PsImgRec));
		if (!recs)
			return -1;			/* leave memtable intact for retry */
		for (uint32_t r = 0; r < m; r++)
		{
			recs[r].key = mt->ents[i + r].key;
			recs[r].block = mt->ents[i + r].block;
			recs[r].lsn = mt->ents[i + r].lsn;
			recs[r].admission_seq = mt->ents[i + r].admission_seq;
			recs[r].page = mt->ents[i + r].page;
			recs[r].growth_lsn = mt->ents[i + r].growth_lsn;
			recs[r].order_id = mt->ents[i + r].order_id;
			recs[r].seg_off = mt->ents[i + r].seg_off;
			recs[r].seg_id = mt->ents[i + r].seg_id;
			recs[r].flags = mt->ents[i + r].flags;
		}

		layer_id = alloc(ctx);
		if (ps_image_layer_write(layer_id, tl, recs, m, mt->page_size,
								 &desc) != 0 ||
			on_layer(ctx, &desc) != 0)
		{
			free(recs);
			return -1;			/* partial flush: memtable kept for retry */
		}
		free(recs);
		i = j;
	}

	free_pages(mt);
	return 0;
}
