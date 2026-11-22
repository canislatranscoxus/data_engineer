-- use this query to explore groups by specie and sex

select concat( specie, "_", sex) as specie_sex, count(*) as num_of_pets
from pets
group by specie, sex
order by specie, sex