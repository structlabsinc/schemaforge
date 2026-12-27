from schemaforge.generators.generic import GenericGenerator

class PostgresGenerator(GenericGenerator):
    def quote_ident(self, ident: str) -> str:
        return f'"{ident}"'

    def generate_migration(self, plan):
        sql = []
        
        # Views may depend on table changes: drop them first, create them last
        deferred = []

        def drop_object(obj):
            on = f" ON {obj.properties['on_table']}" if 'on_table' in obj.properties else ""
            sql.append(f"DROP {obj.obj_type} {obj.name}{on};")

        def create_object(obj, fallback):
            # Views and triggers depend on tables, so they are created last
            target = deferred if obj.obj_type.upper().endswith(('VIEW', 'TRIGGER')) else sql
            if 'raw_sql' in obj.properties:
                target.append(obj.properties['raw_sql'] + ";")
            elif fallback:
                target.append(f"-- Create {obj.obj_type} {obj.name}")

        for obj in plan.dropped_custom_objects:
            drop_object(obj)

        for obj in plan.new_custom_objects:
            create_object(obj, True)

        for old, new in plan.modified_custom_objects:
            drop_object(old)
            create_object(new, False)

        # Tables
        for table in plan.new_tables:
            sql.append(self.create_table_sql(table))
            # Indexes for new tables
            for idx in table.indexes:
                sql.append(self.create_index_sql(idx, table.name))

        for table in plan.dropped_tables:
            sql.append(f"-- WARNING: destructive, all data in {table.name} will be lost")
            sql.append(f"DROP TABLE {self.quote_ident(table.name)};")

        for diff in plan.modified_tables:
            alter = f"ALTER TABLE {self.quote_ident(diff.table_name)}"

            # 1. Remove constraints and indexes before touching columns
            for fk in diff.dropped_fks + [old for old, _ in diff.modified_fks]:
                sql.append(f"{alter} DROP CONSTRAINT {self.quote_ident(fk.name)};")
            for check in diff.dropped_checks:
                sql.append(f"{alter} DROP CONSTRAINT {self.quote_ident(check.name)};")
            for idx in diff.dropped_indexes:
                sql.append(f"DROP INDEX {idx.name};")

            # 2. Columns
            sql.extend(self.rename_warnings(diff))
            for col in diff.added_columns:
                sql.append(f"{alter} ADD COLUMN {self._col_def(col)};")

            for col in diff.dropped_columns:
                sql.append(f"-- WARNING: destructive, data in {diff.table_name}.{col.name} will be lost")
                sql.append(f"{alter} DROP COLUMN {self.quote_ident(col.name)};")

            for old_col, new_col in diff.modified_columns:
                column = f"{alter} ALTER COLUMN {self.quote_ident(new_col.name)}"
                # Type change, with USING so the cast is explicit
                if old_col.data_type != new_col.data_type:
                    sql.append(f"{column} TYPE {new_col.data_type} USING {self.quote_ident(new_col.name)}::{new_col.data_type};")
                # Default goes before NOT NULL
                if old_col.default_value != new_col.default_value:
                    if new_col.default_value:
                        sql.append(f"{column} SET DEFAULT {new_col.default_value};")
                    else:
                        sql.append(f"{column} DROP DEFAULT;")
                if old_col.is_nullable != new_col.is_nullable:
                    if new_col.is_nullable:
                        sql.append(f"{column} DROP NOT NULL;")
                    else:
                        sql.append(f"-- WARNING: fails if {diff.table_name}.{new_col.name} has NULLs; backfill first")
                        sql.append(f"{column} SET NOT NULL;")

            # 3. Add indexes and constraints
            for idx in diff.added_indexes:
                sql.append(self.create_index_sql(idx, diff.table_name))
            for check in diff.added_checks:
                sql.append(f"{alter} ADD CONSTRAINT {self.quote_ident(check.name)} CHECK ({check.expression});")
            for fk in diff.added_fks + [new for _, new in diff.modified_fks]:
                sql.append(f"{alter} ADD {self.fk_clause(fk)};")

        sql.extend(deferred)

        return "\n".join(sql)

    def create_table_sql(self, table):
        stmt = "CREATE "
        if table.is_unlogged:
            stmt += "UNLOGGED "
        stmt += f"TABLE {self.quote_ident(table.name)} (\n"
        
        cols = [f"  {self._col_def(c)}" for c in table.columns]
        
        pk_cols = [c.name for c in table.columns if c.is_primary_key]
        if pk_cols:
            cols.append(f"  PRIMARY KEY ({', '.join([self.quote_ident(c) for c in pk_cols])})")
            
        for check in table.check_constraints:
            name = f"CONSTRAINT {self.quote_ident(check.name)} " if check.name else ""
            cols.append(f"  {name}CHECK ({check.expression})")

        # Add Foreign Keys inline (BUG-001 fix)
        for fk in table.foreign_keys:
            cols.append(f"  {self.fk_clause(fk)}")
            
        stmt += ",\n".join(cols)
        stmt += "\n)"
        
        if table.partition_by:
            stmt += f" PARTITION BY {table.partition_by}"
            
        stmt += ";"
        return stmt

    def create_index_sql(self, index, table_name):
        # Override to support USING method
        stmt = "CREATE "
        if index.is_unique:
            stmt += "UNIQUE "
        stmt += f"INDEX {self.quote_ident(index.name)} ON {self.quote_ident(table_name)} "
        if index.method and index.method != 'btree':
            stmt += f"USING {index.method} "
        stmt += f"({', '.join(index.columns)});"
        return stmt

    def _col_def(self, col):
        base = f"{self.quote_ident(col.name)} {col.data_type}"
        if not col.is_nullable:
            base += " NOT NULL"
        if col.default_value:
            base += f" DEFAULT {col.default_value}"
        return base
