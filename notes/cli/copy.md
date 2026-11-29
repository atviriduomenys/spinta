```nu
mkdir .tmp/cli/copy
cd .tmp/cli/copy


"
d | b | m | property | type    | ref | level | access | uri                       | visibility | title
addresses            |         |     |       |        |                           |            | Addresses
  |   |   |          | prefix  | dct |       |        | http://purl.org/dc/terms/ |            |
  |   | Country      |         | id  |       |        | dct:Location              |            | Country
  |   |   | id       | integer |     | 5     | open   | dct:identifier            | package    | Identifier
" | str trim | save -f base.txt

"
d | b | m | property            | type    | ref | level | access | uri | visibility | title
datasets/gov/rc/ar/uapi/regions |         |     |       |        |     |            | Regions
  |   | Region                  |         | id  |       |        |     |            | Region
  |   |   | id                  | integer |     | 5     | open   |     |            | Identifier
" | str trim | save -f include.txt

"
d | b | m | property              | type    | ref                                     | level | access | uri | visibility | title
datasets/gov/rc/ar/uapi/countries |         |                                         |       |        |     |            | Countries
  |   | Country                   |         | id                                      |       |        |     |            |  
  |   |   | id                    | integer |                                         | 5     | open   |     |            |
  |   |   | region                | ref     | /datasets/gov/rc/ar/uapi/regions/Region | 4     | open   |     |            |
" | str trim | save -f dataset.txt

spinta check dataset.txt base.txt include.txt
spinta copy dataset.txt base.txt include.txt
spinta copy dataset.txt -b base.txt -i include.txt --implied
spinta copy dataset.txt -b base.txt -i include.txt | save -f manifest.txt
cat manifest.txt
spinta check manifest.txt
spinta copy manifest.txt -d datasets/gov/rc/ar/uapi/countries -b base.txt -i include.txt
spinta copy manifest.txt -d datasets/gov/rc/ar/uapi/countries -b base.txt -i include.txt --implied
```
