-- Run this sql to explore the pets data

select specie, count(*) as num_of_pets
from pets
group by 1