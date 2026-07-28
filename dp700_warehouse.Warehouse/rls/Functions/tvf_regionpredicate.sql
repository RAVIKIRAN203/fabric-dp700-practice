CREATE FUNCTION rls.tvf_regionpredicate(@Region as VARCHAR(50))
RETURNS TABLE
WITH SCHEMABINDING
AS
RETURN SELECT 1 AS result
WHERE @Region = 'South' OR IS_MEMBER('admin') = 1 ;