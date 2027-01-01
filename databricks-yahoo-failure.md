# Databricks cannot reach Yahoo

Text copied from two Databricks notebook screenshots, taken on 2027-01-01. Both are on Free Edition serverless compute.

## Bronze with `snapshot_file` blank

`job_driver.py` stopped at `01_bronze`, and no later stage ran:

```text
RuntimeError: Yahoo Finance download failed (RuntimeError: Incomplete download after 3 attempts. No ticker could be downloaded: AAPL (DNSError: Failed to perform, curl: (6) Could not resolve host: query2.finance.yahoo.com (DNS server refused query). See https://curl.se/libcurl/c/libcurl-errors.html first for more details.); MSFT (DNSError: Failed to perform, curl: (6) Could not resolve host: query2.finance.yahoo.com (DNS server refused query). See https://curl.se/libcurl/c/libcurl-errors.html first for more details.); NVDA (DNSError: Failed to perform, curl: (6) Could not resolve host: query2.finance.yahoo.com (DNS server refused query). See https://curl.se/libcurl/c/libcurl-errors.html first for more details.)). Check the tickers and dates and confirm that your workspace can reach Yahoo. If Yahoo throttles the request, retry later.
```

## Direct name lookup, without the pipeline

```python
import socket
print(socket.gethostbyname("query2.finance.yahoo.com"))
```

```text
gaierror: [Errno -3] Temporary failure in name resolution
```

Databricks documents that [Free Edition restricts outbound access to a limited set of trusted domains](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).
