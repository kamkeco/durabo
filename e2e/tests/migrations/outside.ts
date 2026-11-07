// What the bundle test compares (E17, round 6; definitions since round 7, Astra's S1-R6): every
// object of a database outside Ripresa's two schemas and the system's (pg_catalog,
// information_schema, pg_toast, and the temporary schemas the server makes for sessions), with its
// owner, its ACL and what it is. That is the other schemas and what is in them, and the objects of
// no schema: the database itself and its settings, extensions, languages, casts, transforms, access
// methods, event triggers, foreign-data wrappers, servers and user mappings, publications,
// subscriptions, default privileges, large objects, and the comments on any of them. What an object
// is: a routine's definition (pg_get_functiondef; an aggregate's catalog rows), a relation's kind,
// columns with their types, defaults, collations, identity and generation, its options, partition
// bound and key, parents, view, index and sequence definitions, a constraint's, trigger's, rule's,
// policy's and statistics object's definition, a type's catalog row with its enum labels or range,
// operators with their classes and families and their members, a cast's function, context and
// method, a transform's functions, an event trigger's event, tags, function and state, a
// publication's options, tables and schemas, the options of foreign-data wrappers, servers and user
// mappings, an extension's version, a large object's contents (a digest of its pages, each with its
// page number and length, and its length: round 8, Astra's S2-R7, since the stored pages' data
// alone, concatenated, is the same after a write moves bytes to another page), and this database's
// settings and comment. Columns that VACUUM or ANALYZE change (sizes, frozen xids) are left out.
// And the dependencies that change what a drop does without changing any definition above (round
// 8, Astra's S1-R7): a sequence's owning column, in its definition (ALTER SEQUENCE ... OWNED BY, a
// serial's, deptype a; an identity column's, deptype i), and a row of its own for each extension
// membership (deptype e: ALTER EXTENSION ... ADD) and ALTER ... DEPENDS ON EXTENSION (deptype x), and
// for each sequence's ownership, whenever either side is outside the two schemas, so a Ripresa
// object tied to an outside extension or column is seen too. An extension membership or DEPENDS ON
// EXTENSION row is listed as well when its extension is outside the two schemas, wherever that
// extension lives (round 9, Astra's B1-R8): pg_catalog's included, so a Ripresa function tied to
// the always-present plpgsql, or made a member of an extension installed in pg_catalog, is seen,
// as is every member of an extension created after initdb. The system's own rows (plpgsql's
// functions in pg_catalog, members of a built-in extension) stay out. Every other kind of pg_depend row is
// implied by a definition listed already (an index's, a constraint's, a default's, a view's, a
// partition's bound, a type's), or made by the server alone (pinned, toast, row and array types).
// Roles, memberships, tablespaces and parameter privileges are the cluster's, which other tests
// change at any moment: a step's report refuses a write to them instead (cluster.e2e.ts).

import type pg from 'pg';

const OUTSIDE = `
with outside as (
  select n.oid, n.nspname from pg_namespace as n
  where n.nspname not in ('ripresa', 'ripresa_v1', 'pg_catalog', 'information_schema', 'pg_toast')
    and n.nspname !~ '^pg_(toast_)?temp_'
)
select x.kind, x.name, x.owner, x.acl, x.definition from (
  select 'schema' as kind, o.nspname::text as name, pg_get_userbyid(n.nspowner)::text as owner, n.nspacl::text as acl, null::text as definition
    from pg_namespace as n join outside as o on o.oid = n.oid
  union all
  select 'relation ' || c.relkind::text, c.oid::regclass::text, pg_get_userbyid(c.relowner)::text, c.relacl::text,
         concat_ws(' | ', 'persistence ' || c.relpersistence::text, 'of ' || nullif(c.reloftype, 0)::regtype::text,
                   'access method ' || (select a.amname from pg_am as a where a.oid = c.relam),
                   'tablespace ' || (select t.spcname from pg_tablespace as t where t.oid = c.reltablespace),
                   'options ' || c.reloptions::text, 'row security ' || c.relrowsecurity || ' ' || c.relforcerowsecurity,
                   'replica identity ' || c.relreplident::text, 'partition ' || pg_get_expr(c.relpartbound, c.oid),
                   'partitioned by ' || pg_get_partkeydef(c.oid),
                   'inherits ' || (select string_agg(i.inhparent::regclass::text, ', ' order by i.inhseqno) from pg_inherits as i where i.inhrelid = c.oid),
                   case when c.relkind in ('v', 'm') then 'view ' || pg_get_viewdef(c.oid) end,
                   case when c.relkind in ('i', 'I') then 'index ' || pg_get_indexdef(c.oid) ||
                     (select ' clustered ' || x.indisclustered || ' replica identity ' || x.indisreplident from pg_index as x where x.indexrelid = c.oid) end,
                   'sequence ' || (select (to_jsonb(s) - 'seqrelid')::text from pg_sequence as s where s.seqrelid = c.oid),
                   case when c.relkind = 'S' then 'owned by ' ||
                     (select string_agg(pg_describe_object(d.refclassid, d.refobjid, d.refobjsubid) || ' (' || d.deptype::text || ')', ', '
                                        order by d.refobjid, d.refobjsubid)
                        from pg_depend as d
                        where d.classid = 'pg_class'::regclass and d.objid = c.oid and d.objsubid = 0 and d.deptype in ('a', 'i')
                          and d.refclassid = 'pg_class'::regclass and d.refobjsubid > 0) end,
                   'foreign ' || (select (select v.srvname from pg_foreign_server as v where v.oid = f.ftserver) || ' ' || coalesce(f.ftoptions::text, '')
                                  from pg_foreign_table as f where f.ftrelid = c.oid),
                   'columns ' || (select string_agg(concat_ws(' ', quote_ident(a.attname), format_type(a.atttypid, a.atttypmod),
                                                              case when a.attnotnull then 'not null' end, 'default ' || pg_get_expr(d.adbin, d.adrelid),
                                                              'identity ' || nullif(a.attidentity::text, ''), 'generated ' || nullif(a.attgenerated::text, ''),
                                                              'collate ' || nullif(a.attcollation, 0)::regcollation::text, 'storage ' || a.attstorage::text,
                                                              'compression ' || nullif(a.attcompression::text, ''), 'statistics ' || a.attstattarget,
                                                              'options ' || a.attoptions::text, 'fdw options ' || a.attfdwoptions::text,
                                                              'local ' || a.attislocal, 'inherited ' || a.attinhcount), ', ' order by a.attnum)
                                  from pg_attribute as a left join pg_attrdef as d on d.adrelid = a.attrelid and d.adnum = a.attnum
                                  where a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped))
    from pg_class as c join outside as o on o.oid = c.relnamespace
  union all
  select 'column', c.oid::regclass::text || '.' || a.attname, null, a.attacl::text, null
    from pg_attribute as a join pg_class as c on c.oid = a.attrelid join outside as o on o.oid = c.relnamespace
    where a.attacl is not null
  union all
  select 'routine', p.oid::regprocedure::text, pg_get_userbyid(p.proowner), p.proacl::text,
         case when p.prokind = 'a'
              then (to_jsonb(p) - array['oid', 'proowner', 'proacl'] || coalesce((select to_jsonb(a) from pg_aggregate as a where a.aggfnoid = p.oid), '{}'))::text
              else pg_get_functiondef(p.oid) end
    from pg_proc as p join outside as o on o.oid = p.pronamespace
  union all
  select 'type', t.oid::regtype::text, pg_get_userbyid(t.typowner), t.typacl::text,
         concat_ws(' | ', (to_jsonb(t) - array['oid', 'typname', 'typnamespace', 'typowner', 'typacl'])::text,
                   'labels ' || (select string_agg(quote_literal(e.enumlabel), ', ' order by e.enumsortorder) from pg_enum as e where e.enumtypid = t.oid),
                   'range ' || (select (to_jsonb(r) - 'rngtypid')::text from pg_range as r where r.rngtypid = t.oid))
    from pg_type as t join outside as o on o.oid = t.typnamespace
  union all
  select 'operator', p.oid::regoperator::text, pg_get_userbyid(p.oprowner), null,
         (to_jsonb(p) - array['oid', 'oprname', 'oprnamespace', 'oprowner'])::text
    from pg_operator as p join outside as o on o.oid = p.oprnamespace
  union all
  select 'operator class', o.nspname || '.' || c.opcname, pg_get_userbyid(c.opcowner), null,
         (to_jsonb(c) - array['oid', 'opcname', 'opcnamespace', 'opcowner'])::text
    from pg_opclass as c join outside as o on o.oid = c.opcnamespace
  union all
  select 'operator family', o.nspname || '.' || f.opfname, pg_get_userbyid(f.opfowner), null,
         concat_ws(' | ', (to_jsonb(f) - array['oid', 'opfname', 'opfnamespace', 'opfowner'])::text,
                   (select jsonb_agg(to_jsonb(a) - 'oid' - 'amopfamily' order by a.amoplefttype, a.amoprighttype, a.amopstrategy)::text
                      from pg_amop as a where a.amopfamily = f.oid),
                   (select jsonb_agg(to_jsonb(r) - 'oid' - 'amprocfamily' order by r.amproclefttype, r.amprocrighttype, r.amprocnum)::text
                      from pg_amproc as r where r.amprocfamily = f.oid))
    from pg_opfamily as f join outside as o on o.oid = f.opfnamespace
  union all
  select 'collation', o.nspname || '.' || c.collname, pg_get_userbyid(c.collowner), null,
         (to_jsonb(c) - array['oid', 'collname', 'collnamespace', 'collowner'])::text
    from pg_collation as c join outside as o on o.oid = c.collnamespace
  union all
  select 'conversion', o.nspname || '.' || c.conname, pg_get_userbyid(c.conowner), null,
         (to_jsonb(c) - array['oid', 'conname', 'connamespace', 'conowner'])::text
    from pg_conversion as c join outside as o on o.oid = c.connamespace
  union all
  select 'text search configuration', o.nspname || '.' || c.cfgname, pg_get_userbyid(c.cfgowner), null,
         concat_ws(' | ', (to_jsonb(c) - array['oid', 'cfgname', 'cfgnamespace', 'cfgowner'])::text,
                   (select string_agg(format('%s %s %s', m.maptokentype, m.mapseqno, m.mapdict::regdictionary), ', ' order by m.maptokentype, m.mapseqno)
                      from pg_ts_config_map as m where m.mapcfg = c.oid))
    from pg_ts_config as c join outside as o on o.oid = c.cfgnamespace
  union all
  select 'text search dictionary', o.nspname || '.' || d.dictname, pg_get_userbyid(d.dictowner), null,
         (to_jsonb(d) - array['oid', 'dictname', 'dictnamespace', 'dictowner'])::text
    from pg_ts_dict as d join outside as o on o.oid = d.dictnamespace
  union all
  select 'text search parser', o.nspname || '.' || p.prsname, null, null, (to_jsonb(p) - array['oid', 'prsname', 'prsnamespace'])::text
    from pg_ts_parser as p join outside as o on o.oid = p.prsnamespace
  union all
  select 'text search template', o.nspname || '.' || t.tmplname, null, null, (to_jsonb(t) - array['oid', 'tmplname', 'tmplnamespace'])::text
    from pg_ts_template as t join outside as o on o.oid = t.tmplnamespace
  union all
  select 'statistics', o.nspname || '.' || s.stxname, pg_get_userbyid(s.stxowner), null,
         pg_get_statisticsobjdef(s.oid) || ' statistics ' || coalesce(s.stxstattarget::text, 'default')
    from pg_statistic_ext as s join outside as o on o.oid = s.stxnamespace
  union all
  select 'constraint', o.nspname || '.' || c.conname || ' on ' || coalesce(nullif(c.conrelid, 0)::regclass::text, nullif(c.contypid, 0)::regtype::text, '-'),
         null, null, pg_get_constraintdef(c.oid)
    from pg_constraint as c join outside as o on o.oid = c.connamespace
  union all
  select 'trigger', t.tgname || ' on ' || c.oid::regclass::text, null, null, pg_get_triggerdef(t.oid) || ' enabled ' || t.tgenabled::text
    from pg_trigger as t join pg_class as c on c.oid = t.tgrelid join outside as o on o.oid = c.relnamespace
  union all
  select 'policy', p.polname || ' on ' || c.oid::regclass::text, null, null,
         concat_ws(' | ', 'for ' || p.polcmd::text, 'permissive ' || p.polpermissive,
                   'to ' || (select string_agg(case when r.id = 0 then 'public' else pg_get_userbyid(r.id)::text end, ', ' order by 1)
                             from unnest(p.polroles) as r (id)),
                   'using ' || pg_get_expr(p.polqual, p.polrelid), 'with check ' || pg_get_expr(p.polwithcheck, p.polrelid))
    from pg_policy as p join pg_class as c on c.oid = p.polrelid join outside as o on o.oid = c.relnamespace
  union all
  select 'rule', r.rulename || ' on ' || c.oid::regclass::text, null, null, pg_get_ruledef(r.oid) || ' enabled ' || r.ev_enabled::text
    from pg_rewrite as r join pg_class as c on c.oid = r.ev_class join outside as o on o.oid = c.relnamespace
  union all
  select 'extension', e.extname, pg_get_userbyid(e.extowner), null, (to_jsonb(e) - array['oid', 'extname', 'extowner'])::text
    from pg_extension as e join pg_namespace as n on n.oid = e.extnamespace
    where n.nspname not in ('ripresa', 'ripresa_v1')
  union all
  select 'dependency', x.dependent || ' on ' || x.referenced, null, null, x.what
    from (select pg_describe_object(d.classid, d.objid, d.objsubid) as dependent, pg_describe_object(d.refclassid, d.refobjid, d.refobjsubid) as referenced,
                 d.deptype, d.refobjid,
                 case d.deptype when 'e' then 'member of the extension' when 'x' then 'depends on the extension'
                                when 'a' then 'sequence owned by the column' else 'identity sequence of the column' end as what,
                 array[coalesce(i.schema, case when d.classid = 'pg_namespace'::regclass then i.name end,
                                (select en.nspname from pg_extension as e join pg_namespace as en on en.oid = e.extnamespace
                                 where d.classid = 'pg_extension'::regclass and e.oid = d.objid), ''),
                       coalesce(r.schema, case when d.refclassid = 'pg_namespace'::regclass then r.name end,
                                (select en.nspname from pg_extension as e join pg_namespace as en on en.oid = e.extnamespace
                                 where d.refclassid = 'pg_extension'::regclass and e.oid = d.refobjid), '')] as schemas
            from pg_depend as d
            cross join lateral pg_identify_object(d.classid, d.objid, d.objsubid) as i
            cross join lateral pg_identify_object(d.refclassid, d.refobjid, d.refobjsubid) as r
            where d.deptype in ('e', 'x')
               or (d.deptype in ('a', 'i') and d.classid = 'pg_class'::regclass and d.objsubid = 0
                   and d.refclassid = 'pg_class'::regclass and d.refobjsubid > 0
                   and exists (select 1 from pg_class as s where s.oid = d.objid and s.relkind = 'S'))) as x
    where exists (select 1 from unnest(x.schemas) as s (name)
                  where s.name not in ('ripresa', 'ripresa_v1', 'pg_catalog', 'information_schema', 'pg_toast') and s.name !~ '^pg_(toast_)?temp_')
         -- e and x rows reference the extension (schemas[2] is its schema): an extension outside the
         -- two schemas, in pg_catalog too, with a Ripresa object or any object of a post-initdb extension.
         or (x.deptype in ('e', 'x') and x.schemas[2] not in ('ripresa', 'ripresa_v1')
             and (x.schemas[1] in ('ripresa', 'ripresa_v1') or x.refobjid >= 16384))
  union all
  select 'database', d.datname, pg_get_userbyid(d.datdba), d.datacl::text,
         concat_ws(' | ', (to_jsonb(d) - array['oid', 'datname', 'datdba', 'datacl', 'datfrozenxid', 'datminmxid'])::text,
                   'comment ' || shobj_description(d.oid, 'pg_database'))
    from pg_database as d where d.datname = current_database()
  union all
  select 'database setting', coalesce(pg_get_userbyid(nullif(s.setrole, 0))::text, 'every role'), null, null, s.setconfig::text
    from pg_db_role_setting as s join pg_database as d on d.oid = s.setdatabase where d.datname = current_database()
  union all
  select 'language', l.lanname, pg_get_userbyid(l.lanowner), l.lanacl::text, (to_jsonb(l) - array['oid', 'lanname', 'lanowner', 'lanacl'])::text
    from pg_language as l
  union all
  select 'cast', format('%s as %s', c.castsource::regtype, c.casttarget::regtype), null, null,
         format('function %s, context %s, method %s', nullif(c.castfunc, 0)::regprocedure, c.castcontext, c.castmethod)
    from pg_cast as c where c.oid >= 16384
  union all
  select 'transform', format('%s for %s', t.trftype::regtype, l.lanname), null, null,
         format('from %s, to %s', nullif(t.trffromsql, 0)::regprocedure, nullif(t.trftosql, 0)::regprocedure)
    from pg_transform as t join pg_language as l on l.oid = t.trflang
  union all
  select 'access method', a.amname, null, null, format('handler %s, type %s', a.amhandler::regproc, a.amtype)
    from pg_am as a where a.oid >= 16384
  union all
  select 'event trigger', e.evtname, pg_get_userbyid(e.evtowner), null,
         format('on %s, tags %s, function %s, enabled %s', e.evtevent, e.evttags, e.evtfoid::regprocedure, e.evtenabled)
    from pg_event_trigger as e
  union all
  select 'foreign-data wrapper', w.fdwname, pg_get_userbyid(w.fdwowner), w.fdwacl::text,
         format('handler %s, validator %s, options %s', nullif(w.fdwhandler, 0)::regproc, nullif(w.fdwvalidator, 0)::regproc, w.fdwoptions)
    from pg_foreign_data_wrapper as w
  union all
  select 'server', s.srvname, pg_get_userbyid(s.srvowner), s.srvacl::text,
         format('wrapper %s, type %s, version %s, options %s', (select w.fdwname from pg_foreign_data_wrapper as w where w.oid = s.srvfdw),
                s.srvtype, s.srvversion, s.srvoptions)
    from pg_foreign_server as s
  union all
  select 'user mapping', s.srvname || ' for ' || coalesce(pg_get_userbyid(nullif(u.umuser, 0))::text, 'public'), null, null,
         format('options %s', u.umoptions)
    from pg_user_mapping as u join pg_foreign_server as s on s.oid = u.umserver
  union all
  select 'publication', p.pubname, pg_get_userbyid(p.pubowner), null,
         concat_ws(' | ', (to_jsonb(p) - array['oid', 'pubname', 'pubowner'])::text,
                   'tables ' || (select string_agg(r.prrelid::regclass::text || coalesce(' where ' || pg_get_expr(r.prqual, r.prrelid), '')
                                                   || coalesce(' columns ' || r.prattrs::text, ''), ', ' order by r.prrelid::regclass::text)
                                 from pg_publication_rel as r where r.prpubid = p.oid),
                   'schemas ' || (select string_agg(n.nspname::text, ', ' order by n.nspname)
                                  from pg_publication_namespace as s join pg_namespace as n on n.oid = s.pnnspid where s.pnpubid = p.oid))
    from pg_publication as p
  union all
  select 'subscription', s.subname, pg_get_userbyid(s.subowner), null, (to_jsonb(s) - array['oid', 'subname', 'subowner', 'subskiplsn'])::text
    from pg_subscription as s join pg_database as d on d.oid = s.subdbid where d.datname = current_database()
  union all
  select 'default privileges', coalesce(n.nspname::text, 'every schema') || ' ' || a.defaclobjtype::text, pg_get_userbyid(a.defaclrole),
         a.defaclacl::text, null
    from pg_default_acl as a left join pg_namespace as n on n.oid = a.defaclnamespace
    where n.nspname is null or n.nspname not in ('ripresa', 'ripresa_v1')
  union all
  select 'large object', l.oid::text, pg_get_userbyid(l.lomowner), l.lomacl::text,
         -- A page holds LOBLKSIZE (block_size / 4) bytes, so the last page's end is the length.
           (select format('length %s, pages %s', coalesce(max(p.pageno::bigint * (current_setting('block_size')::int / 4) + octet_length(p.data)), 0),
                        md5(coalesce(string_agg(int4send(p.pageno) || int4send(octet_length(p.data)) || p.data, ''::bytea order by p.pageno), ''::bytea)))
            from pg_largeobject as p where p.loid = l.oid)
    from pg_largeobject_metadata as l
  union all
  select 'comment', pg_describe_object(d.classoid, d.objoid, d.objsubid), null, null, d.description
    from pg_description as d cross join lateral pg_identify_object(d.classoid, d.objoid, d.objsubid) as i
    where coalesce(i.schema, case when d.classoid = 'pg_namespace'::regclass then i.name end, '')
            not in ('ripresa', 'ripresa_v1', 'pg_catalog', 'information_schema', 'pg_toast')
      and coalesce(i.schema, case when d.classoid = 'pg_namespace'::regclass then i.name end, '') !~ '^pg_(toast_)?temp_'
) as x
order by x.kind, x.name, x.owner, x.acl, x.definition`;

export interface OutsideObject {
  kind: string;
  name: string;
  owner: string | null;
  acl: string | null;
  definition: string | null;
}

/**
 * The objects outside the two schemas and the system's, read by a superuser (large objects'
 * contents, user mappings' options), with every name schema-qualified: the search path is
 * pg_catalog's alone for the read.
 */
export async function outsideObjects(admin: pg.Client): Promise<OutsideObject[]> {
  await admin.query('begin');
  try {
    await admin.query('set local search_path = pg_catalog');
    return (await admin.query<OutsideObject>(OUTSIDE)).rows;
  } finally {
    await admin.query('commit');
  }
}

/** `kind name` of every object whose row differs between two listings, or that only one has. */
export function changedObjects(before: readonly OutsideObject[], after: readonly OutsideObject[]): string[] {
  const rows = (list: readonly OutsideObject[]): Set<string> => new Set(list.map((o) => JSON.stringify(o)));
  const [b, a] = [rows(before), rows(after)];
  const differ = [...before.filter((o) => !a.has(JSON.stringify(o))), ...after.filter((o) => !b.has(JSON.stringify(o)))];
  return [...new Set(differ.map((o) => `${o.kind} ${o.name}`))].sort();
}
