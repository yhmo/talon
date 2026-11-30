The fixtures contain a TLNSHR02 snapshot wrapping a TLNSHR01 body and
the matching TLNPAL01 log from the encoders at Talon
a575670579a3937eca3ab0f116ac4f384252a3c3. They use generation 7, page
size 4, and the S3 block bucket/object at offset 0, size 16, version v1.
The baseline records 10,000 ms for pages 0, 1 and 2. The appended frame
updates page 0 to 20,000 ms. The upgrade test recovers only two resident
pages, then verifies the compact rewrite.
