# References & Related Literature

This document lists the primary literature, benchmark algorithms, and foundational papers referenced during the design, development, and evaluation of the **I-LinkMonitor** project.

---

## 1. Primary References (Inclusion Dependencies & Incremental Profiling)

1. **Shaabani, N., & Meinel, C. (2017).** *Incremental Discovery of Inclusion Dependencies.* In Proceedings of the 29th International Conference on Scientific and Statistical Database Management (SSDBM '17), Chicago, IL, USA, Article 2, 12 pages.  
   DOI: [10.1145/3085504.3085506](http://dx.doi.org/10.1145/3085504.3085506)  
   *(Primary inspiration for attribute clustering and dynamic stream update operators in I-LinkMonitor).*

2. **Shaabani, N., & Meinel, C. (2019).** *Incrementally updating unary inclusion dependencies in dynamic data.* Distributed and Parallel Databases (DAPD), 37(1), 133–176.  
   DOI: [10.1007/s10619-018-7233-5](https://doi.org/10.1007/s10619-018-7233-5)  
   *(Extended journal consolidation detailing $O(1)$ state transitions, approximate IND logic, and scale-out architectures).*

3. **Shaabani, N., & Meinel, C. (2015).** *Scalable Inclusion Dependency Discovery (S-INDD).* In International Conference on Database Systems for Advanced Applications (DASFAA '15), Springer, LNCS Vol. 9049, pp. 425–440.  
   *(Introduced the concept of attribute clustering over inverted indexes to eliminate redundant intersection operations).*

---

## 2. Static Inclusion Dependency (IND) Algorithms

4. **Bauckmann, J., Leser, U., & Naumann, F. (2006).** *Efficiently Computing Inclusion Dependencies for Schema Discovery (SPIDER).* In Proceedings of the 22nd International Conference on Data Engineering Workshops (ICDEW '06), p. 2.

5. **DeMarchi, F., Lopes, S., & Petit, J.-M. (2009).** *Unary and n-ary inclusion dependency discovery in relational databases (MIND).* Journal of Intelligent Information Systems (JIIS), 32(1), 53–73.

6. **Papenbrock, T., Kruse, S., Quiané-Ruiz, J.-A., & Naumann, F. (2015).** *Divide & Conquer-based Inclusion Dependency Discovery (BINDER).* Proceedings of the VLDB Endowment (PVLDB), 8(7), 774–785.

7. **Kruse, S., Papenbrock, T., & Naumann, F. (2015).** *Scaling Out the Discovery of Inclusion Dependencies (SINDY).* In Proceedings of the Conference Database Systems for Business, Technology and Web (BTW '15), pp. 445–454.


---

## 3. Unique Column Constraints (UCC) & Functional Dependencies (FD)

8. **Wimmer, M., Bauckmann, J., & Naumann, F. (2007).** *FastFD: Discovering Functional Dependencies efficiently.* Information Systems, 32(8), 1176–1190.

9. **Abedjan, Z., Quiané-Ruiz, J.-A., & Naumann, F. (2014).** *Detecting unique column combinations on dynamic data.* In IEEE 30th International Conference on Data Engineering (ICDE '14), pp. 1036–1047.

10. **Papenbrock, T., & Naumann, F. (2016).** *A Progressive Approach to Missing Metadata Discovery.* In Proceedings of the 25th ACM International on Conference on Information and Knowledge Management (CIKM '16), pp. 1049–1058.

---

## 4. Data Quality, Data Profiling & Change Data Capture (CDC)

11. **Naumann, F. (2014).** *Data Profiling Revisited.* ACM SIGMOD Record, 42(4), 40–49.

12. **Abedjan, Z., Golab, L., & Naumann, F. (2015).** *Profiling relational data: a survey.* The VLDB Journal, 24(4), 557–581.
