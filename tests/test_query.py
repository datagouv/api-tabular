import pytest

from api_tabular.core.query import build_sql_query_string

from .conftest import RESOURCE_ID


def test_query_build_limit():
    query_str = []
    result = build_sql_query_string(query_str, page_size=12)
    assert result == "limit=12&order=__id.asc"


def test_query_build_zero_limit():
    result = build_sql_query_string([], page_size=0)
    assert result == "limit=0&order=__id.asc"


def test_query_build_offset():
    query_str = []
    result = build_sql_query_string(query_str, page_size=12, offset=12)
    assert result == "limit=12&offset=12&order=__id.asc"


def test_query_build_sort_asc():
    query_str = ["column_name__sort=asc"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == 'limit=50&order="column_name".asc,__id.asc'


def test_query_build_sort_asc_without_limit():
    query_str = ["column_name__sort=asc"]
    result = build_sql_query_string(query_str)
    assert result == 'order="column_name".asc,__id.asc'


def test_query_build_sort_asc_with_page_in_query():
    query_str = [
        "column_name__sort=asc",
        "page=2",
        "page_size=20",
    ]
    result = build_sql_query_string(query_str)
    assert result == 'order="column_name".asc,__id.asc'


def test_query_build_sort_desc():
    query_str = ["column_name__sort=desc"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == 'limit=50&order="column_name".desc,__id.asc'


def test_query_build_sort_is_deterministic_when_paginating():
    # a sort on a column with duplicate values must keep a unique tie-breaker,
    # otherwise paginating with an offset duplicates and skips rows
    query_str = ["column_name__sort=desc"]
    result = build_sql_query_string(query_str, page_size=50, offset=100)
    assert result == 'limit=50&offset=100&order="column_name".desc,__id.asc'


def test_query_build_sort_with_aggregator_keeps_the_requested_order():
    # __id cannot break ties here (it is not in the GROUP BY), but the requested sort must stay
    query_str = ["column_name__groupby", "column_name__sort=asc"]
    results = build_sql_query_string(query_str, page_size=50).split("&")
    assert 'order="column_name".asc' in results


def test_query_build_multiple_sorts():
    query_str = ["column_name__sort=desc", "other_column__sort=asc"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == 'limit=50&order="column_name".desc,"other_column".asc,__id.asc'


def test_query_build_exact():
    query_str = ["column_name__exact=BIDULE"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == '"column_name"=eq.BIDULE&limit=50&order=__id.asc'


def test_query_build_differs():
    query_str = ["column_name__differs=BIDULE"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == '"column_name"=isdistinct.BIDULE&limit=50&order=__id.asc'


def test_query_build_isnull():
    query_str = ["column_name__isnull"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == '"column_name"=is.null&limit=50&order=__id.asc'


def test_query_build_isnotnull():
    query_str = ["column_name__isnotnull"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == '"column_name"=not.is.null&limit=50&order=__id.asc'


def test_query_build_contains():
    query_str = ["column_name__contains=BIDULE"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == '"column_name"=ilike.*BIDULE*&limit=50&order=__id.asc'


def test_query_build_in():
    query_str = ["column_name__in=value1,value2,value3"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == '"column_name"=in.(value1,value2,value3)&limit=50&order=__id.asc'


def test_query_build_less():
    query_str = ["column_name__less=12"]
    result = build_sql_query_string(query_str, page_size=50, offset=12)
    assert result == '"column_name"=lte.12&limit=50&offset=12&order=__id.asc'


def test_query_build_greater():
    query_str = ["column_name__greater=12"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == '"column_name"=gte.12&limit=50&order=__id.asc'


def test_query_build_multiple():
    query_str = [
        "column_name__exact=BIDULE",
        "column_name__greater=12",
        "column_name__exact=BIDULE",
    ]
    result = build_sql_query_string(query_str, page_size=50)
    assert (
        result
        == '"column_name"=eq.BIDULE&"column_name"=gte.12&"column_name"=eq.BIDULE&limit=50&order=__id.asc'
    )


@pytest.mark.parametrize(
    "query_str, expected, should_fail",
    [
        (
            # only one OR group
            [
                "or=(first_col__exact.BIDULE,second_col__greater.12)",
            ],
            'or=("first_col".eq.BIDULE,"second_col".gte.12)&limit=50&order=__id.asc',
            False,
        ),
        # one OR group + AND conditions
        (
            [
                "first_col__in=BIDULE,TRUC",
                "or=(first_col__exact.BIDULE,second_col__greater.12)",
            ],
            '"first_col"=in.(BIDULE,TRUC)&or=("first_col".eq.BIDULE,"second_col".gte.12)&limit=50&order=__id.asc',
            False,
        ),
        # two OR groups
        (
            [
                "first_col__exact=BIDULE",
                "or=(first_col__exact.BIDULE,second_col__greater.12)",
                "or=(first_col__exact.TRUC,second_col__greater.45,second_col__less.10)",
            ],
            '"first_col"=eq.BIDULE&or=("first_col".eq.BIDULE,"second_col".gte.12)&or=("first_col".eq.TRUC,"second_col".gte.45,"second_col".lte.10)&limit=50&order=__id.asc',
            False,
        ),
        # nested conditions
        (
            [
                "first_col__exact=BIDULE",
                'or=(first_col__exact.TRUC,and("second.col"__greater."12.4","third col"__less.10),"fourth..col"__isnull)',
            ],
            '"first_col"=eq.BIDULE&or=("first_col".eq.TRUC,and("second.col".gte."12.4","third col".lte.10),"fourth..col".is.null)&limit=50&order=__id.asc',
            False,
        ),
        # one OR group + aggregation
        (
            [
                "first_col__exact=BIDULE",
                "or=(first_col__exact.BIDULE,second_col__greater.12)",
                "first_col__groupby",
                "column_name__count",
            ],
            '"first_col"=eq.BIDULE&or=("first_col".eq.BIDULE,"second_col".gte.12)&select="first_col","column_name__count":"column_name".count()&limit=50',
            False,
        ),
        # malformed OR group
        (
            [
                "or=(first_col__exact.BIDULE,second_col__greater.12",
            ],
            None,
            True,
        ),
        (
            [
                "or(first_col__exact.BIDULE,second_col__greater.12)",
            ],
            None,
            True,
        ),
        # forbidden params in OR group
        (
            [
                "or=(first_col__exact.BIDULE,second_col__sort.asc)",
            ],
            None,
            True,
        ),
        *(
            (
                [
                    f"or=(first_col__exact.BIDULE,{forbidden}.12)",
                ],
                None,
                True,
            )
            for forbidden in ["page", "page_size", "columns"]
        ),
        # unknown operators on a quoted column
        *(
            (
                [
                    f"or=({param},second_col__exact.BIDULE)",
                ],
                None,
                True,
            )
            for param in [
                '"first col"__exact_.12',
                '"first col"__unknown."12.4"',
                '"first col"__.12',
            ]
        ),
        # unquoted value containing a dot after a quoted column
        (
            [
                'or=("first col"__exact.12.4,second_col__exact.BIDULE)',
            ],
            None,
            True,
        ),
    ],
)
def test_query_with_or_group(query_str, expected, should_fail):
    if should_fail:
        with pytest.raises(ValueError):
            build_sql_query_string(query_str, page_size=50)
    else:
        result = build_sql_query_string(query_str, page_size=50)
        assert result == expected


@pytest.mark.parametrize(
    "operator, postgrest_operator",
    [
        ("exact", "eq"),
        ("differs", "isdistinct"),
        ("less", "lte"),
        ("greater", "gte"),
        ("strictly_less", "lt"),
        ("strictly_greater", "gt"),
    ],
)
@pytest.mark.parametrize(
    "value",
    ['"12.4"', "12"],
    ids=["quoted_value", "unquoted_value"],
)
def test_query_or_group_with_quoted_column(operator, postgrest_operator, value):
    query_str = [f'or=("first col"__{operator}.{value},second_col__exact.BIDULE)']
    result = build_sql_query_string(query_str, page_size=50)
    assert result == (
        f'or=("first col".{postgrest_operator}.{value},"second_col".eq.BIDULE)'
        "&limit=50&order=__id.asc"
    )


@pytest.mark.parametrize(
    "operator",
    ["EXACT", "Strictly_Greater", "STRICTLY_LESS"],
)
@pytest.mark.parametrize(
    "value",
    ['"12.4"', "12"],
    ids=["quoted_value", "unquoted_value"],
)
def test_query_or_group_with_quoted_column_is_case_insensitive_like_unquoted(operator, value):
    quoted = build_sql_query_string([f'or=("first_col"__{operator}.{value})'], page_size=50)
    unquoted = build_sql_query_string([f"or=(first_col__{operator}.{value})"], page_size=50)
    assert quoted == unquoted


def test_query_or_group_with_quoted_column_isnull():
    query_str = ['or=("first col"__isnull,second_col__exact.BIDULE)']
    result = build_sql_query_string(query_str, page_size=50)
    assert result == 'or=("first col".is.null,"second_col".eq.BIDULE)&limit=50&order=__id.asc'


@pytest.mark.parametrize(
    "operator, postgrest_operator",
    [("strictly_less", "lt"), ("strictly_greater", "gt")],
)
def test_query_or_group_with_unquoted_column_strict_operator(operator, postgrest_operator):
    query_str = [f"or=(first_col__{operator}.12,second_col__exact.BIDULE)"]
    result = build_sql_query_string(query_str, page_size=50)
    assert result == (
        f'or=("first_col".{postgrest_operator}.12,"second_col".eq.BIDULE)&limit=50&order=__id.asc'
    )


def test_query_build_multiple_with_unknown():
    query_str = ["select=numnum"]
    with pytest.raises(ValueError):
        build_sql_query_string(query_str, page_size=50)


@pytest.mark.parametrize(
    "allow_aggregation",
    [
        False,
        True,
    ],
)
def test_query_aggregators(allow_aggregation, mocker):
    if allow_aggregation:
        mocker.patch("api_tabular.config.ALLOW_AGGREGATION_EXCEPTIONS", [RESOURCE_ID])
    query_str = [
        "column_name__groupby",
        "column_name__min",
        "column_name__avg",
    ]
    if not allow_aggregation:
        with pytest.raises(PermissionError):
            build_sql_query_string(query_str, resource_id=RESOURCE_ID, page_size=50)
        return
    results = build_sql_query_string(query_str, resource_id=RESOURCE_ID, page_size=50).split("&")
    assert "limit=50" in results
    assert "order=__id.asc" not in results  # no sort if aggregators
    select = [_ for _ in results if "select" in _]
    assert len(select) == 1
    params = select[0].replace("select=", "").split(",")
    assert all(
        _ in params
        for _ in [
            '"column_name"',
            '"column_name__min":"column_name".min()',
            '"column_name__avg":"column_name".avg()',
        ]
    )


def test_query_specify_columns():
    query_str = ["columns=col1,col2"]
    result = build_sql_query_string(query_str)
    assert result == 'select="col1","col2"&order=__id.asc'


def test_query_specify_columns_and_aggregate():
    query_str = ["columns=col1,col2", "col1__groupby"]
    with pytest.raises(ValueError):
        build_sql_query_string(query_str)
