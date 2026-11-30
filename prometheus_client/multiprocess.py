from collections import defaultdict
import contextlib
import glob
import json
import os
from typing import Any
import warnings

_fcntl: Any
try:
    import fcntl as _fcntl
except ImportError:  # pragma: no cover - Windows
    _fcntl = None

from .metrics import Gauge
from .metrics_core import Metric
from .mmap_dict import MmapedDict
from .samples import Sample
from .utils import floatToGoString

try:  # Python3
    FileNotFoundError
except NameError:  # Python >= 2.5
    FileNotFoundError = IOError


class MultiProcessCollector:
    """Collector for files for multi-process mode."""

    def __init__(self, registry, path=None):
        if path is None:
            # This deprecation warning can go away in a few releases when removing the compatibility
            if 'prometheus_multiproc_dir' in os.environ and 'PROMETHEUS_MULTIPROC_DIR' not in os.environ:
                os.environ['PROMETHEUS_MULTIPROC_DIR'] = os.environ['prometheus_multiproc_dir']
                warnings.warn("prometheus_multiproc_dir variable has been deprecated in favor of the upper case naming PROMETHEUS_MULTIPROC_DIR", DeprecationWarning)
            path = os.environ.get('PROMETHEUS_MULTIPROC_DIR')
        if not path or not os.path.isdir(path):
            raise ValueError('env PROMETHEUS_MULTIPROC_DIR is not set or not a directory')
        self._path = path
        if registry:
            registry.register(self)

    @staticmethod
    def merge(files, accumulate=True):
        """Merge metrics from given mmap files.

        By default, histograms are accumulated, as per prometheus wire format.
        But if writing the merged data back to mmap files, use
        accumulate=False to avoid compound accumulation.
        """
        metrics = MultiProcessCollector._read_metrics(files)
        return MultiProcessCollector._accumulate_metrics(metrics, accumulate)

    @staticmethod
    def _read_metrics(files):
        metrics = {}
        key_cache = {}
        seen = set()

        def _parse_key(key):
            val = key_cache.get(key)
            if not val:
                metric_name, name, labels, help_text = json.loads(key)
                labels_key = tuple(sorted(labels.items()))
                val = key_cache[key] = (metric_name, name, labels, labels_key, help_text)
            return val

        for f in files:
            parsed = _parse_metric_file(f)
            if parsed is None:
                continue
            prefix, pid, identity, is_archive = parsed
            typ = prefix.split('_')[0]

            # A writer must contribute at most once for each kind of metric.
            # This also makes merging the same file list twice idempotent.
            if (prefix, identity) in seen:
                continue
            seen.add((prefix, identity))

            try:
                file_values = MmapedDict.read_all_values_from_file(f)
            except FileNotFoundError:
                if typ == 'gauge' and prefix.split('_', 1)[1].startswith('live'):
                    # Files for 'live*' gauges can be deleted between the glob of collect
                    # and now (via a mark_process_dead call) so don't fail if
                    # the file is missing
                    continue
                raise
            for key, value, timestamp, _ in file_values:
                metric_name, name, labels, labels_key, help_text = _parse_key(key)

                metric = metrics.get(metric_name)
                if metric is None:
                    metric = Metric(metric_name, help_text, typ)
                    metrics[metric_name] = metric

                if typ == 'gauge':
                    metric._multiprocess_mode = prefix.split('_', 1)[1]
                    if is_archive:
                        # Archived 'all' gauges already have their pid label
                        # in the mmap key so they can be aggregated into one
                        # archive file without losing per-process samples.
                        metric.add_sample(name, labels_key, value, timestamp)
                    else:
                        metric.add_sample(name, labels_key + (('pid', pid),), value, timestamp)
                else:
                    # The duplicates and labels are fixed in the next for.
                    metric.add_sample(name, labels_key, value)
        return metrics

    @staticmethod
    def _accumulate_metrics(metrics, accumulate):
        for metric in metrics.values():
            samples = defaultdict(lambda: defaultdict(float))
            sample_timestamps = defaultdict(lambda: defaultdict(float))
            buckets = defaultdict(lambda: defaultdict(float))
            for s in metric.samples:
                name, labels, value, timestamp, exemplar, native_histogram_value = s

                if (
                    metric.type == 'gauge'
                    and metric._multiprocess_mode in (
                        'min', 'livemin',
                        'max', 'livemax',
                        'sum', 'livesum',
                        'mostrecent', 'livemostrecent',
                    )
                ):
                    labels = tuple(l for l in labels if l[0] != 'pid')

                if metric.type == 'gauge':
                    if metric._multiprocess_mode in ('min', 'livemin'):
                        current = samples[labels].setdefault((name, labels), value)
                        if value < current:
                            samples[labels][(name, labels)] = value
                    elif metric._multiprocess_mode in ('max', 'livemax'):
                        current = samples[labels].setdefault((name, labels), value)
                        if value > current:
                            samples[labels][(name, labels)] = value
                    elif metric._multiprocess_mode in ('sum', 'livesum'):
                        samples[labels][(name, labels)] += value
                    elif metric._multiprocess_mode in ('mostrecent', 'livemostrecent'):
                        current_timestamp = sample_timestamps[labels][name]
                        timestamp = float(timestamp or 0)
                        if current_timestamp < timestamp:
                            samples[labels][(name, labels)] = value
                            sample_timestamps[labels][name] = timestamp
                    else:  # all/liveall
                        samples[labels][(name, labels)] = value

                elif metric.type == 'histogram':
                    # A for loop with early exit is faster than a genexpr
                    # or a listcomp that ends up building unnecessary things
                    for l in labels:
                        if l[0] == 'le':
                            bucket_value = float(l[1])
                            # _bucket
                            without_le = tuple(l for l in labels if l[0] != 'le')
                            buckets[without_le][bucket_value] += value
                            break
                    else:  # did not find the `le` key
                        # _sum/_count
                        samples[labels][(name, labels)] += value
                else:
                    # Counter and Summary.
                    samples[labels][(name, labels)] += value

            # Accumulate bucket values.
            if metric.type == 'histogram':
                for labels, values in buckets.items():
                    acc = 0.0
                    for bucket, value in sorted(values.items()):
                        sample_key = (
                            metric.name + '_bucket',
                            labels + (('le', floatToGoString(bucket)),),
                        )
                        if accumulate:
                            acc += value
                            samples[labels][sample_key] = acc
                        else:
                            samples[labels][sample_key] = value
                    if accumulate:
                        samples[labels][(metric.name + '_count', labels)] = acc

            # Convert to correct sample format.
            metric.samples = []
            for _, samples_by_labels in samples.items():
                for (name_, labels), value in samples_by_labels.items():
                    metric.samples.append(Sample(name_, dict(labels), value))
        return metrics.values()

    def collect(self):
        # Without advisory file locks we cannot tell a live writer from a dead
        # one during a scrape, so leave cleanup to mark_process_dead.
        if _fcntl is not None:
            _retire_files(self._path)
        files = glob.glob(os.path.join(self._path, '*.db'))
        return self.merge(files, accumulate=True)


_LIVE_GAUGE_MULTIPROCESS_MODES = {m for m in Gauge._MULTIPROC_MODES if m.startswith('live')}


def mark_process_dead(pid, path=None):
    """Do bookkeeping for when one process dies in a multi-process setup."""
    if path is None:
        path = os.environ.get('PROMETHEUS_MULTIPROC_DIR', os.environ.get('prometheus_multiproc_dir'))
    if not path or not os.path.isdir(path):
        return

    _retire_files(path, str(pid), retire_live=True)


def _retire_files(path, pid=None, retire_live=False):
    with _multiprocess_lock(path):
        for f in glob.glob(os.path.join(path, '*.db')):
            parsed = _parse_metric_file(f)
            if parsed is None:
                continue
            prefix, file_pid, identity, is_archive = parsed
            if is_archive or (pid is not None and file_pid != pid):
                continue

            # If the pid has already been reused, leave the new generation's
            # file alone and only retire the old generation.
            if _file_is_active(f):
                continue

            if prefix.startswith('gauge_live'):
                if not retire_live:
                    continue
                _remove_file(f)
            elif prefix.startswith('gauge_') or prefix in ('counter', 'histogram', 'summary'):
                _archive_file(f, os.path.join(path, prefix + '_archive.db'), prefix, file_pid)


def _parse_metric_file(filename):
    """Return (prefix, pid, identity, is_archive) for a metric file."""
    basename = os.path.basename(filename)
    if not basename.endswith('.db'):
        return None

    parts = basename[:-3].split('_')
    if not parts:
        return None
    if parts[0] == 'gauge':
        if len(parts) < 3:
            return None
        pid = parts[2]
        identity = '_'.join(parts[3:])
        prefix = '_'.join(parts[:2])
        if pid == 'archive':
            return prefix, None, 'archive', True
    elif parts[0] in ('counter', 'histogram', 'summary'):
        if len(parts) < 2:
            return None
        pid = parts[1]
        identity = '_'.join(parts[2:])
        prefix = parts[0]
        if pid == 'archive':
            return prefix, None, 'archive', True
    else:
        return None

    if not identity:
        identity = 'legacy-{}'.format(pid)
    return prefix, pid, identity, False


def _remove_file(filename):
    try:
        os.remove(filename)
    except OSError:
        pass


def _archive_file(source, archive, prefix, pid):
    """Move one dead writer's values into a fixed archive file.

    The source is renamed before it is read so that repeated/concurrent
    mark_process_dead calls cannot archive it more than once.
    """
    temporary = source + '.archiving'
    try:
        os.replace(source, temporary)
    except OSError:
        return

    try:
        archive_dict = MmapedDict(archive)
        try:
            for key, value, timestamp, _ in MmapedDict.read_all_values_from_file(temporary):
                key = _archive_key(prefix, key, pid)
                existing = archive_dict.has_key(key)
                if existing:
                    old_value, old_timestamp = archive_dict.read_value(key)
                else:
                    old_value, old_timestamp = 0.0, 0.0
                if prefix == 'gauge_min':
                    new_value = min(old_value, value) if existing else value
                elif prefix == 'gauge_max':
                    new_value = max(old_value, value) if existing else value
                elif prefix in ('gauge_sum', 'gauge_mostrecent'):
                    if prefix == 'gauge_mostrecent' and old_timestamp >= timestamp:
                        continue
                    new_value = old_value + value if existing and prefix == 'gauge_sum' else value
                elif prefix == 'gauge_all':
                    new_value = value
                else:
                    new_value = old_value + value
                archive_dict.write_value(key, new_value, max(old_timestamp, timestamp))
        finally:
            archive_dict.close()
    except Exception:
        # Put the source back if the archive update failed so a later call can
        # retry instead of silently losing the writer's contribution.
        try:
            os.replace(temporary, source)
        except OSError:
            pass
        raise
    else:
        _remove_file(temporary)


def _archive_key(prefix, key, pid):
    if prefix != 'gauge_all':
        return key

    metric_name, name, labels, help_text = json.loads(key)
    labels = dict(labels)
    labels['pid'] = pid
    return json.dumps([metric_name, name, labels, help_text], sort_keys=True)


def _file_is_active(filename):
    """Return whether a live writer still holds this file's generation lock."""
    if _fcntl is None:
        return False
    try:
        with open(filename, 'rb') as file:
            try:
                _fcntl.flock(file.fileno(), _fcntl.LOCK_EX | _fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            except OSError:
                return False
            _fcntl.flock(file.fileno(), _fcntl.LOCK_UN)
            return False
    except FileNotFoundError:
        return False


@contextlib.contextmanager
def _multiprocess_lock(path):
    lock_path = os.path.join(path, '.prometheus-multiprocess.lock')
    with open(lock_path, 'a+b') as lock_file:
        if _fcntl is not None:
            _fcntl.flock(lock_file.fileno(), _fcntl.LOCK_EX)
        try:
            yield
        finally:
            if _fcntl is not None:
                _fcntl.flock(lock_file.fileno(), _fcntl.LOCK_UN)
