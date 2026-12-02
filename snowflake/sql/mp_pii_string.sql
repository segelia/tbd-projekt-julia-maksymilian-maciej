CASE
  WHEN CURRENT_ROLE() IN (${raw_roles}) THEN val
  WHEN CURRENT_ROLE() = 'SUPPORT' THEN
    CASE SYSTEM$GET_TAG_ON_CURRENT_COLUMN('${tag}')
      WHEN 'NAME'  THEN LEFT(val, 1) || '***'
      WHEN 'EMAIL' THEN '***@' || SPLIT_PART(val, '@', 2)
      WHEN 'PHONE' THEN '***' || RIGHT(REGEXP_REPLACE(val, '[^0-9]', ''), 4)
      WHEN 'IP'    THEN SPLIT_PART(val, '.', 1) || '.' || SPLIT_PART(val, '.', 2) || '.x.x'
      WHEN 'CARD'  THEN val
      ELSE '***'
    END
  WHEN CURRENT_ROLE() = 'MARKETING' THEN
    CASE SYSTEM$GET_TAG_ON_CURRENT_COLUMN('${tag}')
      WHEN 'NAME' THEN REGEXP_REPLACE(val, '(.)(.)', '\\1*')
      WHEN 'EMAIL' THEN '***@' || SPLIT_PART(val, '@', 2)
      WHEN 'PHONE' THEN REPEAT('*', LENGTH(val))
      WHEN 'ADDRESS' THEN '***'
      WHEN 'IP' THEN SPLIT_PART(val, '.', 1) || '.x.x.x'
      WHEN 'CARD' THEN '****'
      ELSE '***'
    END
  ELSE '***'
END
