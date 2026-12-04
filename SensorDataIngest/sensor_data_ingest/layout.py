"""Dynamic Dash layout: app shell with header, navigation bar, and main area."""

import dataclasses

import dash_mantine_components as dmc
from dash_extensions.enrich import (
    DashBlueprint,
    TriggerTransform,
    ServersideOutputTransform,
    DataclassTransform,
    dcc,
    html,
)
import dash_uploader_uppy5 as du

from . import config as cfg


# Regular DataclassTransform assumes all dataclasses are regular client objects (that need to be JSON-serialized
# and -deserialized). It fails to take into account Serverside dataclasses, which are stored as-is.
# TODO: Possible defect?
class SafeDataclassTransform(DataclassTransform):
    """Deal with dataclasses that are not JSON-serialized because they're stored server-side."""
    def _try_load(self, data: object, ann: object | None = None) -> object:
        if dataclasses.is_dataclass(data) and not isinstance(data, type):
            return data
        return super()._try_load(data, ann)

excel_file_types = cfg.config.input.excel_file_extensions
input_file_types = cfg.config.input.datalogger_file_extensions + excel_file_types

header = dmc.Group(
    [
        dmc.Burger(id='burger-button', opened=False, hiddenFrom='md'),      # Mobile only?
        dmc.Title('Sensor Data Ingest'),
    ],
    justify='center',
)

load_save = [
        dmc.CardSection(
            children=
            [
                dmc.Text('Load Data', id='load-label', size='lg', fw='bold'),
                du.Upload(
                    id='select-file',
                    allowed_file_types=input_file_types,
                    auto_proceed=True,
                    max_number_of_files=1000,
                    file_manager_selection_type='both',
                    theme='light',
                    size={'width': '100%', 'height': '75px'},
                    show_selected_files=False,
                    disable_status_bar=True,
                    disable_done_button=True,
                    auto_clear_on_complete=True,
                    hide_drag_over_hint=True,
                ),
            ],
            ta='center',
        ),
        dmc.CardSection(
            dmc.Stack(
                children=[
                    dmc.Group(
                        children=[
                            dmc.Tooltip(
                                dmc.Button('Save', id='save-button', disabled=True),
                                label='Save current data as an Excel file',
                            ),
                            dcc.Upload(
                                dmc.Tooltip(
                                    dmc.Button('Append', id='append-button', disabled=True),
                                    label='Select file(s) to append current data to',
                                ),
                                id='append-file',
                                multiple=False,
                                accept=','.join(excel_file_types),
                                disabled=True,
                                style_disabled={'opacity': 1},
                            ),
                        ],
                        justify='center',
                        gap='xs',
                    ),
                    dmc.Group(
                        dmc.Tooltip(
                            dmc.Button('Clear', id='clear-button', disabled=True, color='red'),
                            label='Clear all data from memory',
                        ),
                        justify='center',
                    ),
                ],
                gap='xs',
            ),
            withBorder=True,
            inheritPadding=True,
            py='xs',
        ),
        dmc.CardSection(
            id='append-batch',
            children=
            [
                dmc.Text('Batch Append', id='append-label', size='lg', fw='bold'),
                du.Upload(
                    id='select-append-batch',
                    allowed_file_types=excel_file_types,
                    auto_proceed=True,
                    max_number_of_files=1000,
                    file_manager_selection_type='both',
                    theme='light',
                    size={'width': '100%', 'height': '75px'},
                    show_selected_files=False,
                    disable_status_bar=True,
                    disable_done_button=True,
                    auto_clear_on_complete=True,
                    hide_drag_over_hint=True,
                ),
            ],
            ta='center',
            display='none',
        ),
    ]

columns = [
    dmc.CardSection(
        dmc.ScrollArea(
            dmc.CheckboxGroup(
                id='select-columns',
                label='Select variables for plotting.',
                children=[
                    dmc.Switch('Single plot', id='single-plot'),
                    dmc.Space(h='sm'),
                    dmc.Stack(
                        id='data-columns',
                        gap='xs',
                    ),
                ],
                pt='lg',           # Without this the ScrollArea hides the top of the text???
            ),
            scrollbars='y',                # May be too rigid in case of very long column names
        ),
        id='inspect-data',
        display='none',
        inheritPadding=True,
        px='md',
    ),
]

navbar = dmc.Card(load_save + columns, withBorder=True, h='100dvh', padding='md')

def make_file_info(
    n: int | None = None,
    filename: str = '',
    attributes: str = '',
) -> dmc.CardSection:
    """Create a card section for one file's file info, progress, and QA results.

    In a batch process, one of these is created for each file, with the suffix n (1, 2, 3, ...)
    ensuring unique IDs. In case of a single file, no suffix is applied to the ID.

    Parameters:
        n  Numeric suffix for the element ID (batch case). If single file, None means no suffix.

    Returns:
        dmc.CardSection: This file's info/progress/QA area
    """

    suffix   = '' if n is None else f'-{n}'
    badge_id = 'saved-badge' if n is None else {'type': 'saved-badge', 'index': n}
    return  dmc.CardSection(
                dmc.Group(
                    children=[
                        dmc.LoadingOverlay(id=f'wait-please{suffix}',
                                           loaderProps={'type': 'dots' if n is not None else 'oval'},
                                           overlayProps={'backgroundOpacity': 0 if n is not None else 0.2},
                                           visible=False,
                                           mt=25,
                                          ),
                        dmc.Stack(
                            children=[
                                dcc.Markdown(filename, id=f'file-name{suffix}', mathjax=True,
                                             style={'fontSize': '18px', 'fontWeight': 'bold'},
                                             className='compact-md'),
                                dmc.Group(
                                    children=[
                                        dmc.Text(attributes, id=f'file-attributes{suffix}'),
                                        dmc.Badge(
                                            'Saved',
                                            id=badge_id,
                                            ml='sm',
                                            display='none',
                                        ),
                                    ],
                                ),
                            ],
                            py='xs',
                            mt=25,
                            w='48%',
                            gap=0,
                            style={'display': 'flex', 'flexWrap': 'wrap'},
                        ),
                        dmc.Stack(
                            id=f'sanity-checks{suffix}',
                            py='xs',
                            mt=25,
                            mr=20,
                            w='48%',
                            gap=0,
                            style={'display': 'flex', 'flexWrap': 'wrap'},
                        ),
                        *(
                            [dcc.Store(id={'type': 'batch-download-url', 'index': n})]
                            if n is not None else []
                        ),
                    ],
                    justify='space-between',
                    style={'position': 'relative'},
                ),
                id=f'file-info{suffix}',
                withBorder=True,
                mt=-25 if n is not None else None,
            )

page_main = dmc.Card(
    id='show-data',
    children=[
        dmc.Modal(
            dmc.Text(id='error-text'),
            title=dmc.Text(id='error-title', fw='bold'),
            id='read-error',
            zIndex=10000,
        ),
        make_file_info(),
        html.Div(id='batch-file-sections'),
        dmc.CardSection(
            dcc.Graph(
                id='stacked-graphs',
            ),
            id='plot-area',
            py='xs',
            display='none',
        ),
    ],
)

layout = dmc.AppShell(
                children=[
                    dmc.AppShellHeader(header, px=25),
                    dmc.AppShellNavbar(navbar),
                    dmc.AppShellMain(page_main,
                                        pt=17,
                                        ml=10,
                                    ),
                    dcc.Store(
                        id='files-context',
                        data={
                            'files': [], 'unsaved': False, 'upload_id': '',
                            'qa_status': 'none', 'qa_range': [], 'no_save': False,
                            'start_batch': False, 'batch_completed': False,
                        },
                    ),
                    dcc.Location(id='download-location', refresh=True),
                    html.Div(id='batch-downloads', style={'display': 'none'}),
                    dcc.Store(id='frame-store'),
                    dcc.Store(id='file-counter'),
                    dcc.Store(id='next-file'),
                    dcc.Store(id='append-pairs'),
                ],
                header={'height': 50},
                navbar={
                    'width': 270,
                    'breakpoint': 'md',
                    'collapsed': {'mobile': True},
                },
            )

blueprint: DashBlueprint = DashBlueprint(
            transforms=[SafeDataclassTransform(), TriggerTransform(), ServersideOutputTransform()],
)
blueprint.layout = dmc.MantineProvider(layout)
