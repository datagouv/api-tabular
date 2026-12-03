import re
from collections import defaultdict

from api_tabular.core.utils import is_aggregation_allowed


def build_sql_query_string(
    request_arg: list,
    resource_id: str | None = None,
    page_size: int | None = None,
    offset: int = 0,
) -> str:
    sql_query = []
    order_by = []
    aggregators = defaultdict(list)
    for arg in request_arg:
        if arg.startswith("or=("):
            # top level "and=(...)" should not happen
            sql_query.append(parse_operator(query=arg, operator="or", top_level=True))
            continue
        _split = arg.split("=")
        # filters are expected to have the syntax `<column_name>__<operator>=<value>`
        if len(_split) == 2:
            _filter, _is_sort = add_filter(*_split)
            if _is_sort:
                order_by.append(_filter)
            elif _filter:
                sql_query.append(_filter)
        # aggregators are expected to have the syntax `<column_name>__<operator>`
        # is(not)null also has this syntax but is a filter
        elif len(_split) == 1:
            if _split[0].split("__")[1] in ["isnull", "isnotnull"]:
                _filter, _ = add_filter(_split[0], "")
                sql_query.append(_filter)
            else:
                column, operator = add_aggregator(_split[0])
                if column:
                    aggregators[operator].append(column)
        else:
            raise ValueError(f"argument '{arg}' could not be parsed")
    if aggregators:
        if resource_id and not is_aggregation_allowed(resource_id):
            raise PermissionError(
                f"Aggregation parameters `{'`, `'.join(aggregators.keys())}` "
                f"are not allowed for resource '{resource_id}'"
            )
        agg_query = "select="
        for operator in aggregators:
            if operator == "groupby":
                agg_query += f"{','.join(aggregators[operator])},"
            else:
                for column in aggregators[operator]:
                    # aggregated columns are named `<column_name>__<operator>`
                    # we pop the heading and trailing " that were added upstream
                    # and put them around the new column name
                    agg_query += f'"{column[1:-1]}__{operator}":{column}.{operator}(),'
        # we pop the trailing comma (it's always there, by construction)
        sql_query.append(agg_query[:-1])
    if page_size is not None:
        sql_query.append(f"limit={page_size}")
    if offset >= 1:
        sql_query.append(f"offset={offset}")
    if not aggregators:
        # __id is unique, it breaks the ties of the requested sort: without it, rows sharing
        # the same value are returned in an arbitrary order that varies from one query to the
        # next, so offset-based pagination duplicates some rows and skips others.
        # It can't be added alongside aggregators though, as it's not in the GROUP BY.
        order_by.append("__id.asc")
    if order_by:
        sql_query.append(f"order={','.join(order_by)}")
    q = "&".join(sql_query)
    if q.count("select=") > 1:
        raise ValueError("the argument `columns` cannot be set alongside aggregators")
    return q


def get_column_and_operator(argument: str) -> tuple[str, str]:
    *column_split, comparator = argument.split("__")
    normalized_comparator = comparator.lower()
    # handling headers with "__" and special characters
    # we're escaping the " because they are the encapsulators of the label
    column = '"{}"'.format("__".join(column_split).replace('"', '\\"'))
    return column, normalized_comparator


def add_filter(
    argument: str,
    value: str,
    *,
    in_operator: bool = False,
) -> tuple[str | None, bool]:
    if argument in ["page", "page_size"]:  # processed differently
        if in_operator:
            raise ValueError(f"Argument `{argument}` can't be set within an operator")
        return None, False
    if argument == "columns":
        if in_operator:
            raise ValueError(f"Argument `{argument}` can't be set within an operator")
        if '"' in value:
            raise ValueError('Forbidden character `"` in a column name')
        columns = ",".join(f'"{col}"' for col in value.split(","))
        return f"select={columns}", False
    if "__" in argument:
        column, normalized_comparator = get_column_and_operator(argument)
        # when encapsulated in an OR statement, the syntax is `col.eq.val` instead of `col=eq.val`
        op = "." if in_operator else "="
        if normalized_comparator == "sort":
            if in_operator:
                raise ValueError(f"Argument `{argument}` can't be set within an operator")
            return f"{column}.{value}", True
        elif normalized_comparator == "exact":
            return f"{column}{op}eq.{value}", False
        elif normalized_comparator == "differs":
            return f"{column}{op}isdistinct.{value}", False
        elif normalized_comparator == "isnull":
            return f"{column}{op}is.null", False
        elif normalized_comparator == "isnotnull":
            return f"{column}{op}not.is.null", False
        elif normalized_comparator == "contains":
            return f"{column}{op}ilike.*{value}*", False
        elif normalized_comparator == "notcontains":
            return f"{column}{op}not.ilike.*{value}*", False
        elif normalized_comparator == "in":
            return f"{column}{op}in.({value})", False
        elif normalized_comparator == "notin":
            return f"{column}{op}not.in.({value})", False
        elif normalized_comparator == "less":
            return f"{column}{op}lte.{value}", False
        elif normalized_comparator == "greater":
            return f"{column}{op}gte.{value}", False
        elif normalized_comparator == "strictly_less":
            return f"{column}{op}lt.{value}", False
        elif normalized_comparator == "strictly_greater":
            return f"{column}{op}gt.{value}", False
    raise ValueError(f"argument '{argument}={value}' could not be parsed")


def add_aggregator(argument: str) -> tuple[str, str]:
    operator = None
    if "__" in argument:
        column, operator = get_column_and_operator(argument)
    if operator in ["avg", "count", "max", "min", "sum", "groupby"]:
        return column, operator
    raise ValueError(f"argument '{argument}' could not be parsed")


def split_top_level(s: str) -> list[str]:
    # we can't .split(",") as there may be commas within the params (if nested)
    # so we need a custom "split by ',' if ',' not within parentheses"
    parts = []
    current = ""
    depth = 0
    for char in s:
        if char == "(":
            depth += 1
            current += char
        elif char == ")":
            depth -= 1
            current += char
        elif char == "," and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += char
    if current:
        parts.append(current)
    return parts


def find_arg_val(param: str) -> tuple[str, str]:
    # the operator is not checked here, add_filter validates it like for unquoted columns
    quoted_column = re.match(r'^"([^"]*)"__', param)
    if quoted_column:
        # we drop the double quotes around the column as they will be added back in get_column_and_operator
        column_prefix = f"{quoted_column.group(1)}__"
        operator_value = param[quoted_column.end() :]
    else:
        column_prefix, operator_value = "", param
    operator, dot, value = operator_value.partition(".")
    # a quoted value is kept as is, an unquoted one can't contain a dot
    value_is_valid = re.fullmatch(r'"[^"]*"', value) or not re.search(r'[".]', value)
    if not dot or '"' in operator or not value_is_valid:
        raise ValueError(f"argument '{param}' could not be parsed")
    return column_prefix + operator, value


def parse_operator(query: str, operator: str, top_level: bool = False):
    # only the top level operator has an "=", nested operators are "or(...)" and "and(...)"
    if not query.endswith(")"):
        raise ValueError(f"argument '{query}' could not be parsed")
    postgrest_params = []
    # we can safely assume that there will be one result for the regex
    params = split_top_level(
        re.findall(rf"^{operator}{'=' if top_level else ''}\((.*)\)$", query)[0]
    )
    for param in params:
        if param.startswith(("and(", "or(")):
            # recursively adding the nested conditions
            postgrest_params.append(parse_operator(query=param, operator=param.split("(")[0]))
        else:
            if param.endswith(("__isnull", "__isnotnull")):
                postgrest_params.append(
                    add_filter(
                        param.replace('"', ""),
                        "",
                        in_operator=True,
                    )[0]
                )
            else:
                # if a special character is in the column name and/or value, the problematic item should be encapsulated in double quotes
                # so we have 4 possibles cases: col__op.val, "col.umn"__op.val, col__op."val.ue" and "col.umn"__op."val.ue"
                argument, value = find_arg_val(param)
                postgrest_params.append(add_filter(argument, value, in_operator=True)[0])
    return f"{operator}{'=' if top_level else ''}({','.join(postgrest_params)})"
