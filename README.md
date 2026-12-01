# pairwise-recent-files-prune

## 领域

应用开发

## 主题

最近文件列表去重与失效清理

## 说明

条目按文件标识去重、失效按存在性标记、写盘按变更即存。

## 目录

- `desktop/__init__.py`
- `desktop/recent.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_recent.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
